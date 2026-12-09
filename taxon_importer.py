"""Import spreadsheet taxonomy into the Specify taxon tree used by the Picturae project."""

import argparse
import logging
from uuid import uuid4

import pandas as pd

from gen_import_utils import remove_two_index
from get_configs import get_config
from sql_csv_utils import SqlCsvTools
from taxon_parse_utils import remove_qualifiers
import time_utils


LICHEN_PARENT = "Fungus/Lichens"
TREE_DEF_ID = 1  # The Botany tree used by the original importer.
NAME_COLUMNS = ["Genus", "Species", "Rank 1", "Epithet 1", "Rank 2", "Epithet 2"]
DERIVED_COLUMNS = ["gen_spec", "fullname", "first_intra", "taxname"]
# (TaxonTreeDefItemID, RankID) from the project's Specify tree definition.
INFRASPECIFIC_RANKS = {
    "subsp.": (14, 230),
    "var.": (15, 240),
    "subvar.": (16, 250),
    "f.": (17, 260),
    "subf.": (21, 270),
}


def cell_text(value):
    if pd.isna(value):
        return ""
    text = str(value).strip()
    return "" if text.casefold() in {"nan", "none", "<na>"} else text


def parent_name(value):
    """The Family cell identifies an existing grouping node in this collection."""
    label = cell_text(value)
    words = " ".join(label.casefold().replace("/", " ").split())
    if not label or words in {"fungus lichen", "fungus lichens"}:
        return LICHEN_PARENT
    if words == "life":
        return "Life"
    return label


def clean_name(value):
    return " ".join(remove_qualifiers(cell_text(value)).split())


class TaxonomyImporter:
    """Resolve and create taxa in Specify from the names supplied on the spreadsheet."""

    def __init__(self, record_full: pd.DataFrame, config, logging_level, tnrs_ignore=False):
        # The final optional argument is accepted for callers using the old signature.
        self.record_full = record_full
        self.config = config
        self.logger = logging.getLogger(f"Client.{self.__class__.__name__}")
        self.logger.setLevel(logging_level)
        self.sql_csv_tools = SqlCsvTools(config=config, logging_level=self.logger.getEffectiveLevel())
        self.init_all_vars()

    def init_all_vars(self):
        self.new_taxa = []
        self.inherited_redactions = set()
        self._parent_ids = {}
        self._found_ids = {}
        self.created_by_agent = self.config.IMPORTER_AGENT_ID

    def normalize_schema(self):
        columns = {str(col).strip().casefold(): col for col in self.record_full.columns}
        aliases = {"Hybrid": ("hybrid", "ishybrid")}
        for name in [*NAME_COLUMNS, "Author", "Family", "qualifier", "Hybrid"]:
            keys = aliases.get(name, (name.casefold(), name.casefold().replace(" ", "")))
            source = next((columns[key] for key in keys if key in columns), None)
            if source is None:
                self.record_full[name] = ""
            elif source != name:
                self.record_full.rename(columns={source: name}, inplace=True)

        self.record_full["Family"] = self.record_full["Family"].map(parent_name)
        self.record_full["Hybrid"] = (
            self.record_full["Hybrid"].astype(str).str.strip().str.casefold()
            .isin(["true", "t", "1", "yes", "y"])
        )
        if "CatalogNumber" not in self.record_full:
            self.record_full["CatalogNumber"] = self.record_full.index.astype(str).str.zfill(9)
        if "CSV_batch" not in self.record_full:
            self.record_full["CSV_batch"] = "batch_1"

    @staticmethod
    def taxon_concat(row):
        parts = [row[col] for col in NAME_COLUMNS]
        gen_spec = clean_name(" ".join(parts[:2]))
        first_intra = clean_name(" ".join(parts[:4]))
        full_name = clean_name(" ".join(parts))
        epithet = next((part for part in (parts[5], parts[3], parts[1], parts[0]) if part), "")
        return gen_spec, full_name, first_intra, clean_name(epithet)

    def prepare_names(self, use_prepared=False):
        """Accept taxonomy-only input and the parsed name columns of a Picturae export."""
        self.normalize_schema()
        frame = self.record_full
        frame[NAME_COLUMNS] = frame[NAME_COLUMNS].apply(lambda col: col.map(cell_text))
        frame["Author"] = frame["Author"].map(cell_text)
        raw_ids = frame.get("taxon_id", pd.Series(index=frame.index, dtype="Int64"))
        ids = pd.to_numeric(raw_ids, errors="coerce")
        frame["taxon_id"] = ids.where(ids.gt(0) & ids.mod(1).eq(0)).astype("Int64")
        frame["missing_rank"] = frame["Rank 1"].eq("") & frame["Epithet 1"].ne("")

        if use_prepared and all(col in frame for col in DERIVED_COLUMNS):
            # Older exports may contain a shortened hybrid name and its complete spelling.
            if "hybrid_base" in frame:
                hybrid_names = frame["hybrid_base"].map(cell_text)
                restore = frame["Hybrid"] & hybrid_names.ne("")
                frame.loc[restore, "fullname"] = hybrid_names[restore]
            frame[DERIVED_COLUMNS] = frame[DERIVED_COLUMNS].apply(lambda col: col.map(clean_name))
        else:
            names = [self.taxon_concat(row) for _, row in frame[NAME_COLUMNS].iterrows()]
            frame[DERIVED_COLUMNS] = pd.DataFrame(names, columns=DERIVED_COLUMNS, index=frame.index)

        frame["Genus"] = frame["Genus"].map(clean_name)
        group_only = frame["fullname"].isin(["", "missing taxon in row"])
        # The parser can also put the original Family spelling into fullname on these rows.
        no_genus = frame["Genus"].eq("")
        group_only |= no_genus & frame["fullname"].map(parent_name).eq(frame["Family"])
        frame.loc[group_only, ["gen_spec", "first_intra"]] = ""
        for col in ("fullname", "taxname"):
            frame.loc[group_only, col] = frame.loc[group_only, "Family"]

    def group_id(self, name):
        if name not in self._parent_ids:
            rows = self.sql_csv_tools.get_records(
                "SELECT TaxonID FROM taxon WHERE TaxonTreeDefID = %s AND FullName = %s",
                params=(TREE_DEF_ID, name),
            )
            if not rows:
                raise ValueError(f"Spreadsheet parent {name!r} was not found in Specify tree {TREE_DEF_ID}")
            if len(rows) != 1:
                raise ValueError(f"Spreadsheet parent {name!r} matches multiple nodes in Specify tree {TREE_DEF_ID}")
            self._parent_ids[name] = rows[0][0]
        return self._parent_ids[name]

    def _matches_under(self, parent_id, column, value):
        """Walk upwards from indexed name/ID matches, including taxa below intermediate ranks."""
        # column is selected internally from the two fixed query forms in find_taxon.
        sql = f"""
            WITH RECURSIVE lineage (match_id, parent_id, depth) AS (
                SELECT TaxonID, ParentID, 1 FROM taxon
                WHERE TaxonTreeDefID = %s AND {column} = %s
                UNION ALL
                SELECT l.match_id, t.ParentID, l.depth + 1
                FROM lineage l JOIN taxon t ON t.TaxonID = l.parent_id
                WHERE l.parent_id <> %s AND COALESCE(t.FullName, '') <> %s
            )
            SELECT match_id, depth FROM lineage WHERE parent_id = %s ORDER BY depth, match_id
        """
        # Life is also the tree root. Do not climb out of the lichen grouping
        # and count one of its taxa as a match for a row assigned to Life.
        return self.sql_csv_tools.get_records(sql, params=(TREE_DEF_ID, value, parent_id, LICHEN_PARENT, parent_id))

    def find_taxon(self, full_name, parent_id, *, hybrid=False, taxname="", id_hint=None):
        """Find a stored name within this branch. A parser ID can disambiguate matching records."""
        key = (parent_id, full_name, hybrid, taxname if hybrid else "", id_hint)
        if key in self._found_ids:
            return self._found_ids[key]

        rows = self._matches_under(parent_id, "FullName", full_name)
        if not rows and (hybrid or " subsp. " in full_name or " var. " in full_name):
            # Preserve the project's existing hybrid and infraspecific database lookups.
            candidate = self.sql_csv_tools.taxon_get(name=full_name, hybrid=hybrid, taxname=taxname)
            if pd.notna(candidate) and candidate:
                rows = self._matches_under(parent_id, "TaxonID", candidate)
        if not rows:
            return None

        # Prefer the supplied ID if it is one of the valid matches. Otherwise
        # prefer the closest match, e.g. a genus placed directly under Life.
        ids = [taxon_id for taxon_id, _ in rows]
        if id_hint in ids:
            found = id_hint
        elif len(rows) == 1 or rows[0][1] < rows[1][1]:
            found = ids[0]
        else:
            raise ValueError(f"Multiple Specify matches for {full_name!r} below parent ID {parent_id}: {ids}")
        self._found_ids[key] = found
        return found

    def _existing_id(self, row, group_id):
        if row.fullname == row.Family:
            return group_id
        hint = int(row.taxon_id) if pd.notna(row.taxon_id) else None
        return self.find_taxon(row.fullname, group_id, hybrid=row.Hybrid,
                               taxname=row.taxname, id_hint=hint)

    def check_taxa_against_database(self):
        """Record Specify matches and flag new genera before inserting any taxa."""
        ids, new_genera = [], []
        checked = {}
        for row in self.record_full.itertuples(index=False):
            key = (row.Family, row.Genus, row.fullname, row.Hybrid, row.taxname, row.taxon_id)
            if key not in checked:
                group = self.group_id(row.Family)
                taxon_id = self._existing_id(row, group)
                new_genus = taxon_id is None and bool(row.Genus) and self.find_taxon(row.Genus, group) is None
                checked[key] = taxon_id, new_genus
            taxon_id, new_genus = checked[key]
            ids.append(taxon_id)
            new_genera.append(new_genus)
        self.record_full["taxon_id"] = pd.array(ids, dtype="Int64")
        self.record_full["new_genus"] = new_genera
        codes, _ = pd.factorize(self.record_full["fullname"], sort=True)
        self.record_full["taxon_idx"] = pd.array(codes, dtype="Int64")

    @staticmethod
    def taxon_assign_defitem(taxon_string):
        """Use the most specific rank in a name with two infraspecific ranks."""
        for word in reversed(taxon_string.split()):
            if word in INFRASPECIFIC_RANKS:
                return INFRASPECIFIC_RANKS[word]
        return 13, 220

    def _new_taxon_fields(self, row, name):
        if name == row.Genus:
            return 12, 180
        if name == row.gen_spec:
            return 13, 220
        base = row.gen_spec if name == row.first_intra else row.first_intra
        added_part = name.removeprefix(base + " ")
        tree_item, rank = self.taxon_assign_defitem(added_part)
        if rank == 220:
            raise ValueError(f"Missing or unrecognized infraspecific rank in {name!r}, "
                             f"barcode {row.CatalogNumber}")
        return tree_item, rank

    def _insert_taxon(self, row, name, parent_id, tree_item, rank):
        guid = str(uuid4())
        timestamp = time_utils.get_pst_time_now_string()
        terminal = name == row.fullname
        author = row.Author if terminal and rank >= 220 and not row.Hybrid else ""
        short_name = row.taxname if terminal and row.taxname else name.split()[-1]

        fields = {
            "TimestampCreated": timestamp,
            "TimestampModified": timestamp,
            "Version": 1,
            "Author": author,
            "FullName": name,
            "GUID": guid,
            "IsAccepted": True,
            "IsHybrid": bool(terminal and row.Hybrid),
            "Name": short_name,
            "RankID": rank,
            "TaxonTreeDefID": TREE_DEF_ID,
            "ParentID": parent_id,
            "ModifiedByAgentID": self.created_by_agent,
            "CreatedByAgentID": self.created_by_agent,
            "TaxonTreeDefItemID": tree_item,
        }
        values, columns = remove_two_index(list(fields.values()), list(fields))
        statement = self.sql_csv_tools.create_insert_statement(tab_name="taxon", col_list=columns, val_list=values)
        self.sql_csv_tools.insert_table_record(sql=statement.sql, params=statement.params)
        taxon_id = self.sql_csv_tools.get_one_match(tab_name="taxon", id_col="TaxonID", key_col="GUID", match=guid)
        if pd.isna(taxon_id) or not taxon_id:
            raise RuntimeError(f"Could not retrieve inserted taxon {name!r} for barcode {row.CatalogNumber}")
        if parent_id in self.inherited_redactions or self.sql_csv_tools.get_is_taxon_id_redacted(taxon_id=parent_id):
            self.inherited_redactions.add(taxon_id)
        self.new_taxa.append(name)
        self.logger.info("Created taxon %s (TaxonID %s)", name, taxon_id)
        return taxon_id

    def resolve_taxon(self, row):
        """Reuse an existing determination or insert missing ranks from genus down."""
        group = self.group_id(row.Family)
        existing = self._existing_id(row, group)
        if existing is not None:
            return existing
        if not row.Genus:
            raise ValueError(f"Cannot place new taxon {row.fullname!r} without a genus, barcode {row.CatalogNumber}")

        names = dict.fromkeys(name for name in (row.Genus, row.gen_spec, row.first_intra, row.fullname) if name)
        levels = [(name, *self._new_taxon_fields(row, name)) for name in names]
        parent_id = group
        for name, tree_item, rank in levels:
            terminal = name == row.fullname
            taxon_id = self.find_taxon(name, parent_id, hybrid=terminal and row.Hybrid,
                                       taxname=row.taxname if terminal else "")
            if taxon_id is None:
                taxon_id = self._insert_taxon(row, name, parent_id, tree_item, rank)
            parent_id = taxon_id
        return parent_id

    def run_all(self):
        self.prepare_names()
        self.check_taxa_against_database()
        ids = [self.resolve_taxon(row) for row in self.record_full.itertuples(index=False)]
        self.record_full["taxon_id"] = pd.array(ids, dtype="Int64")
        return self.record_full


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Import spreadsheet taxonomy into Specify.")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    parser.add_argument("--input", required=True, help="Taxonomy CSV")
    parser.add_argument("--config", required=True, help="Config name, e.g. Botany_PIC")
    parser.add_argument("--tnrs_ignore", help=argparse.SUPPRESS)  # Legacy command lines.
    args = parser.parse_args()
    frame = pd.read_csv(args.input, dtype=str)
    importer = TaxonomyImporter(record_full=frame, config=get_config(config=args.config),
                                logging_level=logging.DEBUG if args.verbose else logging.INFO)
    importer.run_all()
