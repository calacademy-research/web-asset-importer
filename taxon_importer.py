import pandas as pd
import numpy as np
from taxon_parse_utils import remove_qualifiers
from string_utils import str_to_bool
import logging
from sql_csv_utils import SqlCsvTools
from get_configs import get_config
import argparse
import sys
from datetime import datetime
from gen_import_utils import unique_ordered_list, remove_two_index
import time_utils
from uuid import uuid4

starting_time_stamp = datetime.now()

class TaxonomyImporter:
    """
    TaxonomyImporter:
    Clean spreadsheet taxonomy and import it into Specify.

    Args:
        record_full (pd.DataFrame): working dataframe (will be modified in-place)
        tnrs_ignore (bool): unused compatibility argument for older callers
        logging_level: logging level INFO, WARNING , DEBUG etc ....
    """

    def __init__(self, record_full: pd.DataFrame, config, logging_level):
        self.record_full = record_full

        self.config = config


        self.logger = logging.getLogger(f"Client.{self.__class__.__name__}")
        self.logger.setLevel(logging_level)

        self.sql_csv_tools = SqlCsvTools(config=self.config, logging_level=self.logger.getEffectiveLevel())
        self.init_all_vars()


    def normalize_schema(self):
        """
        Accept flexible column capitalization/spacing and normalize to:
          Family, Genus, Species, qualifier, Rank 1, Epithet 1, Rank 2, Epithet 2, Hybrid
        Converts 'ishybrid' to boolean Hybrid if present.
        """
        lower_cols = {c.strip().lower(): c for c in self.record_full.columns}

        def pick(*alts):
            for a in alts:
                if a.lower() in lower_cols:
                    return lower_cols[a.lower()]
            return None

        m = {
            "Family": pick("family"),
            "Author": pick("author"),
            "Genus": pick("genus"),
            "Species": pick("species"),
            "qualifier": pick("qualifier"),
            "Rank 1": pick("rank 1", "rank1"),
            "Epithet 1": pick("epithet 1", "epithet1"),
            "Rank 2": pick("rank 2", "rank2"),
            "Epithet 2": pick("epithet 2", "epithet2"),
            "Hybrid": pick("hybrid", "ishybrid"),
        }

        # create missing expected columns as empty strings
        for std, src in m.items():
            if src is None:
                self.record_full[std] = ""
            else:
                self.record_full.rename(columns={src: std}, inplace=True)

        # Coerce Hybrid
        self.record_full["Hybrid"] = (
            self.record_full["Hybrid"]
            .astype(str)
            .str.strip()
            .str.lower()
            .isin(["true", "t", "1", "yes", "y"])
        )

        # Supply a record identifier for taxonomy-only input.
        if "CatalogNumber" not in self.record_full.columns:
            self.record_full["CatalogNumber"] = (
                self.record_full.index.astype(str).str.zfill(9)
            )

        if "CSV_batch" not in self.record_full.columns:
            self.record_full["CSV_batch"] = "batch_1"

    def taxon_concat(self, row):
        """taxon_concat:
                parses taxon columns to check taxon database, adds the Genus species, ranks, and Epithets,
                in the correct order, to create new taxon fullname in self.fullname. so that can be used for
                database checks.
            args:
                row: a row from a csv file containing taxon information with correct column names

        """
        # defining empty strings for parsed taxon substrings
        full_name = ""
        tax_name = ""
        first_intra = ""
        gen_spec = ""
        column_sets = [
            ['Genus', 'Species', 'Rank 1', 'Epithet 1', 'Rank 2', 'Epithet 2'],
            ['Genus', 'Species', 'Rank 1', 'Epithet 1'],
            ['Genus', 'Species']
        ]

        for columns in column_sets:
            for column in columns:
                index = self.record_full.columns.get_loc(column)
                if pd.notna(row.iloc[index]) and row.iloc[index] != '':
                    if columns == column_sets[0]:
                        full_name += f" {row.iloc[index]}"
                    elif columns == column_sets[1]:
                        first_intra += f" {row.iloc[index]}"
                    elif columns == column_sets[2]:
                        gen_spec += f" {row.iloc[index]}"

        full_name = full_name.strip()
        first_intra = first_intra.strip()
        gen_spec = gen_spec.strip()

        second_epithet_in = row.iloc[self.record_full.columns.get_loc('Epithet 2')]
        first_epithet_in = row.iloc[self.record_full.columns.get_loc('Epithet 1')]
        spec_in = row.iloc[self.record_full.columns.get_loc('Species')]
        genus_in = row.iloc[self.record_full.columns.get_loc('Genus')]

        # changing name variable based on condition
        if pd.notna(second_epithet_in) and second_epithet_in != '':
            tax_name = remove_qualifiers(second_epithet_in)
        elif pd.notna(first_epithet_in) and first_epithet_in != '':
            tax_name = remove_qualifiers(first_epithet_in)
        elif pd.notna(spec_in) and spec_in != '':
            tax_name = remove_qualifiers(spec_in)
        elif pd.notna(genus_in) and genus_in != '':
            tax_name = remove_qualifiers(genus_in)
        else:
            return "", "missing taxon in row", "", ""

        return tuple(" ".join(remove_qualifiers(name).split())
                     for name in (gen_spec, full_name, first_intra, tax_name))

    def missing_data_masks(self):
        """
        Taxonomy-only masks (subset of original):
        - missing_rank_csv: when both Rank 1 and Rank 2 are missing but an epithet is present
        - missing_family_csv: rows missing Family
        """
        rank1_missing = (self.record_full['Rank 1'].isna() | (self.record_full['Rank 1'] == '')) & \
                        (self.record_full['Epithet 1'].notna() & (self.record_full['Epithet 1'] != ''))

        rank2_missing = (self.record_full['Rank 2'].isna() | (self.record_full['Rank 2'] == '')) & \
                        (self.record_full['Epithet 2'].notna() & (self.record_full['Epithet 2'] != ''))

        missing_rank_csv = self.record_full.loc[rank1_missing & rank2_missing]

        missing_family = (self.record_full['Family'].isna() |
                          (self.record_full['Family'] == '') |
                          (self.record_full['Family'].isnull()))
        missing_family_csv = self.record_full.loc[missing_family]

        return missing_rank_csv, missing_family_csv

    def flag_missing_data(self):
        """
        Check the original rank constraints. A parent is resolved when a new genus needs one.
        """
        missing_rank_csv, _ = self.missing_data_masks()

        if len(missing_rank_csv) > 0:
            key = "folder_barcode" if "folder_barcode" in missing_rank_csv else "CatalogNumber"
            item_set = sorted(set(missing_rank_csv[key].astype(str)))
            batch_set = sorted(set(missing_rank_csv['CSV_batch']))
            raise ValueError(f"Taxonomic names with 2 missing ranks at covers: {item_set} in batches {batch_set}")

    def col_clean(self):
        """parses and cleans dataframe columns until ready for upload.
            runs dependent function taxon concat
        """
        # converting hybrid column to true boolean
        self.record_full['Hybrid'] = self.record_full['Hybrid'].apply(str_to_bool)

        # removing leading and trailing space from taxa
        tax_cols = ['Genus', 'Species', 'Rank 1', 'Epithet 1', 'Rank 2', 'Epithet 2', 'Author', 'Family']
        existing_tax_cols = [c for c in tax_cols if c in self.record_full.columns]
        self.record_full[existing_tax_cols] = self.record_full[existing_tax_cols].map(
            lambda x: x.strip() if isinstance(x, str) else x
        )

        # filling in missing subtaxa ranks for first infraspecific rank
        self.record_full['missing_rank'] = (pd.isna(self.record_full[f'Rank 1']) & pd.notna(
                                           self.record_full[f'Epithet 1'])) | \
                                           ((self.record_full[f'Rank 1'] == '') & (self.record_full[f'Epithet 1'] != ''))

        self.record_full['missing_rank'] = self.record_full['missing_rank'].astype(bool)

        placeholder_rank = (pd.isna(self.record_full['Rank 1']) | (self.record_full['Rank 1'] == '')) & \
                           (self.record_full['missing_rank'] == True)

        # Set 'Rank 1' to 'subsp.' where the condition is True
        self.record_full.loc[placeholder_rank, 'Rank 1'] = 'subsp.'

        # parsing taxon columns into derived strings
        derived = ['gen_spec', 'fullname', 'first_intra', 'taxname']
        if self.record_full.empty:
            self.record_full[derived] = ""
        else:
            self.record_full[derived] = self.record_full.apply(self.taxon_concat, axis=1, result_type='expand')


    def prepare_names(self, use_prepared=False):
        """Accept either taxonomy columns or the names already prepared by the Picturae parser."""
        self.normalize_schema()
        frame = self.record_full
        frame['Family'] = frame['Family'].fillna('').astype(str).str.strip()
        frame['Genus'] = frame['Genus'].fillna('').astype(str).str.strip()
        frame['Author'] = frame['Author'].fillna('').astype(str).str.strip()
        derived = ['gen_spec', 'fullname', 'first_intra', 'taxname']
        if use_prepared and all(col in frame for col in derived):
            if 'hybrid_base' in frame:
                complete = frame['hybrid_base'].fillna('').astype(str).str.strip()
                restore = frame['Hybrid'] & complete.ne('')
                frame.loc[restore, 'fullname'] = complete[restore]
            for col in derived:
                frame[col] = frame[col].fillna('').astype(str).map(remove_qualifiers).str.strip()
            missing_name = frame['Genus'].ne('') & frame['fullname'].isin(['', 'missing taxon in row'])
            if missing_name.any():
                names = frame.loc[missing_name].apply(self.taxon_concat, axis=1, result_type='expand')
                frame.loc[missing_name, derived] = names.to_numpy()
        else:
            self.flag_missing_data()
            self.col_clean()
        raw_ids = frame.get('taxon_id', pd.Series(index=frame.index, dtype='Int64'))
        ids = pd.to_numeric(raw_ids, errors='coerce')
        frame['taxon_id'] = ids.where(ids.gt(0) & ids.mod(1).eq(0)).astype('Int64')


    def taxon_process_row(self, row):
        """applies taxon_get to a row of the picturae python dataframe"""
        if not row['fulltaxon']:
            return None, False
        if not row['Genus']:
            return self.find_taxon(row['fulltaxon']), False
        taxon_id = self.sql_csv_tools.taxon_get(
                        name=row['fulltaxon'],
                        hybrid=str_to_bool(row['Hybrid']),
                        taxname=row['taxname']
        )
        # Check for new genus to verify family assignment
        new_genus = False
        if taxon_id is None:
            genus_id = self.sql_csv_tools.taxon_get(
                name=row['Genus'],
                hybrid=str_to_bool(row['Hybrid']),
                taxname=row['taxname']
            )
            if genus_id is None:
                new_genus = True

        return taxon_id, new_genus


    def check_taxa_against_database(self):
        """check_taxa_against_database:
                concatenates every taxonomic column together to get the full taxonomic name,
                checks full taxonomic name against database and retrieves taxon_id if present
                and None if absent from the database.
        """
        if self.record_full.empty:
            self.record_full['new_genus'] = pd.Series(dtype=bool)
            self.record_full['taxon_idx'] = pd.Series(dtype='Int64')
            return
        names = self.record_full['fullname']
        self.record_full['fulltaxon'] = names.where(
            ~names.isin(['', 'missing taxon in row']), self.record_full['Family']
        )

        # take the first occurrence of Hybrid/taxname/Genus per fulltaxon
        key_df = (
            self.record_full
            .loc[:, ['fulltaxon', 'Hybrid', 'taxname', 'Genus']]
            .dropna(subset=['fulltaxon'])
            .groupby('fulltaxon', as_index=False)
            .first()
        )

        # Apply your lookup exactly once per unique fulltaxon
        taxon_process_output = key_df.apply(lambda row: self.taxon_process_row(row), axis=1, result_type='expand')
        taxon_process_output.columns = ['taxon_id', 'new_genus']

        # Enforce unique index
        taxon_map_df = (
            key_df[['fulltaxon']]
            .join(taxon_process_output)
            .set_index('fulltaxon', verify_integrity=True)
        )

        # Factorize yields [0..n-1] in the order of appearance; use sort=True if you want alphabetical stability
        codes, uniques = pd.factorize(taxon_map_df.index, sort=True)
        taxon_map_df['fulltaxon_idx'] = codes  # Int64 dtype by default

        # Map the results back
        self.record_full['taxon_id'] = self.record_full['fulltaxon'].map(taxon_map_df['taxon_id'])
        self.record_full['new_genus'] = self.record_full['fulltaxon'].map(taxon_map_df['new_genus'])
        self.record_full['taxon_idx'] = self.record_full['fulltaxon'].map(taxon_map_df['fulltaxon_idx'])

        # Keep nullable Int64
        self.record_full['taxon_id'] = self.record_full['taxon_id'].astype(pd.Int64Dtype())
        self.record_full['taxon_idx'] = self.record_full['taxon_idx'].astype(pd.Int64Dtype())

        self.record_full.drop(columns=['fulltaxon'], inplace=True)


    #===============import_operations==============

    def init_all_vars(self):
        empty_lists = ['taxon_list', 'parent_list', 'new_taxa']

        for empty_list in empty_lists:
            setattr(self, empty_list, [])

        init_list = ['taxon_id', 'full_name', 'tax_name',
                     'determination_guid', 'name_id',
                     'author_sci', 'family', 'gen_spec_id',
                     'family_id', 'redacted']

        for param in init_list:
            setattr(self, param, None)

        self.inherited_redactions = set()
        self.created_by_agent = self.config.IMPORTER_AGENT_ID



    def assign_col_dtypes(self):
        """just in case csv import changes column dtypes, resetting at top of file,
            re-standardizing null and nan records to all be pd.NA() and
            evaluate strings into booleans
        """
        # setting datatypes for columns
        string_list = self.record_full.columns.to_list()

        self.record_full[string_list] = self.record_full[string_list].astype(str)

        self.record_full = self.record_full.replace({'True': True, 'False': False}).infer_objects(copy=False)

        self.record_full = self.record_full.replace([None, 'nan', np.nan, '<NA>'], '')


    def taxon_assign_defitem(self, taxon_string):
        """taxon_assign_defitme: assigns, taxon rank and treeitemid number,
                                based on subtrings present in taxon name.
            args:
                taxon_string: the taxon string or substring, which before assignment
        """
        def_tree = 13
        rank_id = 220
        if "subsp." in taxon_string:
            def_tree = 14
            rank_id = 230
        if "var." in taxon_string:
            def_tree = 15
            rank_id = 240
        if "subvar." in taxon_string:
            def_tree = 16
            rank_id = 250
        if " f. " in taxon_string:
            def_tree = 17
            rank_id = 260
        if "subf." in taxon_string:
            def_tree = 21
            rank_id = 270

        return def_tree, rank_id


    def populate_fields(self, row):
        """populate_fields:
               this populates all the
               initialized data fields per row for input into database,
               make sure to check column list is correct so that the
               row indexes are assigned correctly.
           args:
                row: a row from a botany specimen csv dataframe containing the required columns

        """
        self.barcode = str(row.CatalogNumber).zfill(9)
        self.full_name = row.fullname
        self.tax_name = row.taxname
        self.gen_spec = row.gen_spec
        self.qualifier = row.qualifier
        self.genus = row.Genus
        self.family_name = row.Family
        self.is_hybrid = row.Hybrid
        self.author = getattr(row, "Author", "")
        self.first_intra = row.first_intra

        self.taxon_id = row.taxon_id

        if hasattr(row, "cover_notes"):
            self.tax_notes = row.cover_notes
        else:
            self.tax_notes = ""


    def populate_taxon(self):
        """populate taxon: creates a taxon list, which checks different rank levels in the taxon,
                         as genus must be uploaded before species , before sub-taxa etc...
                         has cases for hybrid plants, uses regex to separate out sub-taxa hybrids,
                          uses parsed lengths to separate out genus level and species level hybrids.
                        cf. qualifiers already seperated, so less risk of confounding notations.
        """
        self.gen_spec_id = None
        self.taxon_list = []

        if not self.genus and self.full_name in ("", "missing taxon in row", self.family_name):
            self.taxon_id = self.find_taxon(self.family_name) if self.family_name else None
            if self.family_name and self.missing_taxon_id(self.taxon_id):
                raise ValueError(f"Family {self.family_name!r} not found in Specify for barcode {self.barcode}")
            return

        if not self.is_hybrid:
            self.taxon_id = self.sql_csv_tools.taxon_get(name=self.full_name)
        else:
            self.taxon_id = self.sql_csv_tools.taxon_get(name=self.full_name,
                                                         taxname=self.tax_name, hybrid=True)

        # append taxon full name
        if self.missing_taxon_id(self.taxon_id):

            if not self.genus:
                raise ValueError(f"Cannot create taxon {self.full_name!r} without a genus, barcode {self.barcode}")
            self.taxon_list.append(self.full_name)

            # check base name if base name differs e.g. if var. or subsp.
            if self.full_name != self.first_intra and self.first_intra != self.gen_spec:
                self.first_intra_id = self.sql_csv_tools.taxon_get(name=self.first_intra)
                if self.missing_taxon_id(self.first_intra_id):
                    self.taxon_list.append(self.first_intra)

            if self.full_name != self.gen_spec and self.gen_spec != self.genus:
                self.gen_spec_id = self.sql_csv_tools.taxon_get(name=self.gen_spec)
                # adding base name to taxon_list
                if self.missing_taxon_id(self.gen_spec_id):
                    self.taxon_list.append(self.gen_spec)

                # base value for gen spec id is set as None so will work either way.
                # checking for genus id
            if self.full_name != self.genus:
                self.genus_id = self.sql_csv_tools.taxon_get(name=self.genus)
                # adding genus name if missing
                if self.missing_taxon_id(self.genus_id):
                    self.taxon_list.append(self.genus)

            self.new_taxa.extend(self.taxon_list)
        else:
            pass


    def generate_taxon_fields(self, index, taxon):
        """generates necessary fields for creating new taxon fields
            args:
                index: index num in the taxon list.
                taxon: the taxon name in the taxon list ,
                       iterrated through from highest to lowest rank"""
        taxon_guid = uuid4()
        rank_name = taxon
        if taxon == self.genus:
            # Only a new genus needs the spreadsheet parent. It may be any existing tree node.
            parent_id = self.find_taxon(self.family_name) if self.family_name else None
            if self.missing_taxon_id(parent_id):
                raise ValueError(f"Cannot create genus {taxon!r} for barcode {self.barcode}: "
                                 f"spreadsheet Family {self.family_name!r} has no matching TaxonID")
        else:
            parent_id = self.sql_csv_tools.taxon_get(name=self.parent_list[index + 1])
        if taxon == self.full_name:
            rank_end = self.tax_name
        else:
            rank_end = taxon.split()[-1]

        author_insert = self.author

        if rank_name != self.family_name and rank_name != self.genus:
            tree_item_id, rank_id = self.taxon_assign_defitem(taxon_string=rank_name)
        elif rank_name == self.genus:
            rank_id = 180
            tree_item_id = 12
        else:
            rank_id = 140
            tree_item_id = 11

        if taxon != self.full_name or rank_id < 220 or self.is_hybrid:
            author_insert = ''

        return author_insert, tree_item_id, rank_end, parent_id, taxon_guid, rank_id


    @staticmethod
    def missing_taxon_id(value):
        """Check whether a normalized taxon ID is missing."""
        return pd.isna(value) or not value


    def find_taxon(self, full_name):
        """Look up a taxon directly by its stored FullName."""
        return self.sql_csv_tools.get_one_match(
            tab_name="taxon",
            id_col="TaxonID",
            key_col="FullName",
            match=full_name,
        )

    def create_taxon(self):
        """create_taxon: populates the taxon table iteratively by adding higher taxa first,
                         before lower taxa. Assigns taxa ranks and TaxonTreedefItemID.
                         Using parent list in order to populate parent ids, by using the parsed
                         rank levels of each taxon name.
        """
        self.parent_list = [self.full_name, self.first_intra, self.gen_spec, self.genus, self.family_name]
        self.parent_list = unique_ordered_list(self.parent_list)
        for taxon in reversed(self.taxon_list):
            index = self.parent_list.index(taxon)

            (author_insert, tree_item_id, rank_end,
             parent_id, taxon_guid, rank_id) = \
                self.generate_taxon_fields(index=index, taxon=taxon)

            if parent_id is None or pd.isna(parent_id) or parent_id == "":
                raise ValueError(f"Cannot insert taxon {taxon!r}: "
                                 f"parent {self.parent_list[index + 1]!r} returned no TaxonID")

            inherited = (parent_id in self.inherited_redactions
                         or self.sql_csv_tools.get_is_taxon_id_redacted(taxon_id=parent_id))
            if inherited:
                self.redacted = True

            column_list = ['TimestampCreated',
                           'TimestampModified',
                           'Version',
                           'Author',
                           'FullName',
                           'GUID',
                           'IsAccepted',
                           'IsHybrid',
                           'Name',
                           'RankID',
                           'TaxonTreeDefID',
                           'ParentID',
                           'ModifiedByAgentID',
                           'CreatedByAgentID',
                           'TaxonTreeDefItemID']

            value_list = [f"{time_utils.get_pst_time_now_string()}",
                          f"{time_utils.get_pst_time_now_string()}",
                          1,
                          author_insert,
                          f"{taxon}",
                          f"{taxon_guid}",
                          True,
                          self.is_hybrid,
                          f"{rank_end}",
                          f"{rank_id}",
                          1,
                          f"{parent_id}",
                          f"{self.created_by_agent}",
                          f"{self.created_by_agent}",
                          f"{tree_item_id}"
                          ]

            value_list, column_list = remove_two_index(value_list, column_list)

            sql_statement = self.sql_csv_tools.create_insert_statement(tab_name="taxon", col_list=column_list,
                                                                       val_list=value_list)

            self.sql_csv_tools.insert_table_record(sql=sql_statement.sql, params=sql_statement.params)

            if inherited:
                inserted_id = self.sql_csv_tools.get_one_match(tab_name="taxon", id_col="TaxonID",
                                                               key_col="GUID", match=str(taxon_guid))
                if not self.missing_taxon_id(inserted_id):
                    self.inherited_redactions.add(inserted_id)
            logging.info(f"taxon: {taxon} created")

    def resolve_taxon(self, row):
        """Use the parsed ID or stored name before creating any missing ranks."""
        self.populate_fields(row)
        if not self.missing_taxon_id(self.taxon_id):
            return int(self.taxon_id)
        search_name = self.full_name
        if not search_name or search_name == "missing taxon in row":
            search_name = self.family_name
        if not search_name:
            return None
        self.taxon_id = self.find_taxon(search_name)
        if self.missing_taxon_id(self.taxon_id):
            self.populate_taxon()
            if self.taxon_list:
                self.create_taxon()
                self.taxon_id = self.find_taxon(search_name)
                if self.missing_taxon_id(self.taxon_id):
                    raise RuntimeError(f"Could not retrieve TaxonID for {search_name!r}, barcode {self.barcode}")
        return self.taxon_id

    def run_all(self):
        """Clean the taxonomy, look up stored names, and insert missing ranks."""
        self.prepare_names()
        self.check_taxa_against_database()
        self.assign_col_dtypes()
        ids = [self.resolve_taxon(row) for row in self.record_full.itertuples(index=False)]
        self.record_full['taxon_id'] = pd.array(ids, dtype='Int64')
        return self.record_full


if __name__ == "__main__":
    def parse_bool(v: str) -> bool:
        if isinstance(v, bool):
            return v
        val = str(v).strip().lower()
        if val in {"true", "t", "1", "yes", "y"}:
            return True
        if val in {"false", "f", "0", "no", "n"}:
            return False
        raise argparse.ArgumentTypeError(f"Expected true/false, got: {v}")


    parser = argparse.ArgumentParser(
        description="Run taxonomy-only cleaning (TaxonCleaner) on a CSV."
    )

    parser.add_argument(
        "-v", "--verbose",
        action="count",
        default=0,
        help="Increase verbosity. -v = DEBUG. Default = INFO."
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Path to input CSV containing taxonomy columns.",
    )

    parser.add_argument(
        "--config",
        required=True,
        help="Config name (string) used by get_config(), e.g. 'Botany_PIC'.",
    )
    parser.add_argument(
        "--tnrs_ignore",
        type=parse_bool,
        default=False,
        help=argparse.SUPPRESS,
    )

    args = parser.parse_args()

    # Load input CSV
    try:
        df = pd.read_csv(args.input, dtype=str)
    except Exception as e:
        logging.error(f"Failed to read input CSV '{args.input}': {e}")
        sys.exit(1)

    use_config = get_config(config=args.config)

    tax_importer = TaxonomyImporter(
        record_full=df,
        config=use_config,
        logging_level=args.verbose,
    )

    tax_importer.run_all()
