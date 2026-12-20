"""
=============================================================================
CENTRAL CONFIGURATION & DATASET REGISTRY
=============================================================================
Framework Layer  : Operational (Configuration & Governance)
Description      : This module is the single source of truth for the entire
                   migration pipeline. It defines the schema maps, Snowflake
                   target schemas, validation rules, and Snowflake settings for
                   all four supported datasets:

                     1. chicago_taxi   — Chicago Taxi Trips (pilot dataset)
                     2. stats19        — UK Road Safety Data (DfT, GOV.UK)
                     3. nhs_pca        — NHS Prescription Cost Analysis Monthly Data (NHSBSA)
                     4. companies_house — Companies House Free Data Product

=============================================================================
"""

import os

# Snowflake settings are defined in the SNOWFLAKE_* variables below.


# MySQL source database settings (shared across all datasets)
DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
    "port": int(os.getenv("MYSQL_PORT", "3307")),
    "user": os.getenv("MYSQL_USER", "root"),
    "user-configured": os.getenv("MYSQL_PASSWORD", ""),
}

# ─────────────────────────────────────────────────────────────────────────────
# SNOWFLAKE TARGET SETTINGS
# ─────────────────────────────────────────────────────────────────────────────
# SNOWFLAKE TARGET SETTINGS
# Shared approved key-pair authentication configuration.
# The private-key passphrase is deliberately not stored in this file.
# ─────────────────────────────────────────────────────────────────────────────
SNOWFLAKE_ACCOUNT = os.getenv('SNOWFLAKE_ACCOUNT', '')
SNOWFLAKE_USER = os.getenv('SNOWFLAKE_USER', '')
SNOWFLAKE_AUTHENTICATOR = "keypair"
SNOWFLAKE_PRIVATE_KEY_FILE = os.getenv('SNOWFLAKE_PRIVATE_KEY_FILE', '')
SNOWFLAKE_PRIVATE_KEY_FILE_PWD = os.getenv('SNOWFLAKE_PRIVATE_KEY_FILE_PWD', '')  # Blank means the key must be unencrypted.
SNOWFLAKE_PASSWORD = os.getenv('SNOWFLAKE_PASSWORD', '')  # Used only if SNOWFLAKE_AUTHENTICATOR is set to "user-configured".
SNOWFLAKE_ROLE = os.getenv('SNOWFLAKE_ROLE', '')
SNOWFLAKE_WAREHOUSE = os.getenv('SNOWFLAKE_WAREHOUSE', '')
SNOWFLAKE_DATABASE = os.getenv('SNOWFLAKE_DATABASE', '')
SNOWFLAKE_SCHEMA = "RAW"

# ─────────────────────────────────────────────────────────────────────────────
# DATASET REGISTRY
# Each entry defines everything the pipeline needs to migrate one dataset.
# ─────────────────────────────────────────────────────────────────────────────

DATASETS = {

    # =========================================================================
    # 1. CHICAGO TAXI TRIPS  (original pilot dataset)
    # Source : City of Chicago Open Data Portal
    # Scale  : ~200K rows (pilot subset), 5 tables
    # =========================================================================
    "chicago_taxi": {
        "display_name": "Chicago Taxi Trips (City of Chicago Open Data Portal)",
        "db_name":      "chicago_taxi_legacy",
        "sf_schema":   "chicago_taxi_migrated",
        "migration_model": "Big Bang",

        # Schema map format:
        # { "source_table": { "source_col": ("target_col", "BQ_TYPE", "transform_fn") } }
        "schema_map": {
            "trips": {
                "trip_id":                  ("trip_id",               "STRING",    "identity"),
                "taxi_id":                  ("taxi_id",               "STRING",    "identity"),
                "trip_start_timestamp":     ("trip_start_timestamp",  "TIMESTAMP", "parse_datetime"),
                "trip_end_timestamp":       ("trip_end_timestamp",    "TIMESTAMP", "parse_datetime"),
                "trip_seconds":             ("trip_duration_seconds", "INTEGER",   "to_int"),
                "trip_miles":               ("trip_distance_miles",   "FLOAT64",   "to_float"),
                "pickup_census_tract":      ("pickup_census_tract",   "STRING",    "identity"),
                "dropoff_census_tract":     ("dropoff_census_tract",  "STRING",    "identity"),
                "pickup_community_area":    ("pickup_area_id",        "INTEGER",   "to_int"),
                "dropoff_community_area":   ("dropoff_area_id",       "INTEGER",   "to_int"),
                "fare":                     ("fare_amount",           "FLOAT64",   "to_float"),
                "tips":                     ("tip_amount",            "FLOAT64",   "to_float"),
                "tolls":                    ("toll_amount",           "FLOAT64",   "to_float"),
                "extras":                   ("extras_amount",         "FLOAT64",   "to_float"),
                "trip_total":               ("total_amount",          "FLOAT64",   "to_float"),
                "payment_type":             ("payment_type",          "STRING",    "identity"),
                "company":                  ("company_name",          "STRING",    "identity"),
            },
            "payment_methods": {
                "payment_id":   ("payment_id",   "INTEGER", "to_int"),
                "payment_type": ("payment_type", "STRING",  "identity"),
                "is_cashless":  ("is_cashless",  "BOOLEAN", "to_bool"),
            },
            "companies": {
                "company_id":   ("company_id",   "INTEGER", "to_int"),
                "company_name": ("company_name", "STRING",  "identity"),
                "active":       ("is_active",    "BOOLEAN", "to_bool"),
            },
            "community_areas": {
                "area_id":               ("area_id",     "INTEGER", "to_int"),
                "community_area_number": ("area_number", "INTEGER", "to_int"),
                "area_name":             ("area_name",   "STRING",  "identity"),
            },
            "trip_locations": {
                "trip_id":                    ("trip_id",           "STRING",  "identity"),
                "pickup_centroid_latitude":   ("pickup_latitude",   "FLOAT64", "to_float"),
                "pickup_centroid_longitude":  ("pickup_longitude",  "FLOAT64", "to_float"),
                "dropoff_centroid_latitude":  ("dropoff_latitude",  "FLOAT64", "to_float"),
                "dropoff_centroid_longitude": ("dropoff_longitude", "FLOAT64", "to_float"),
            },
        },

        # AI schema matching: ALL ground-truth target columns must be in this pool.
        "ai_matching_targets": {
            "trips": [
                "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp",
                "trip_duration_seconds", "trip_distance_miles",
                "pickup_area_id", "dropoff_area_id",
                "fare_amount", "tip_amount", "toll_amount", "extras_amount",
                "total_amount", "payment_type", "company_name",
            ],
            "payment_methods": ["payment_id", "payment_type", "is_cashless"],
            "companies": ["company_id", "company_name", "is_active"],
            "community_areas": ["area_id", "area_number", "area_name"],
            "trip_locations": [
                "trip_id", "pickup_latitude", "pickup_longitude",
                "dropoff_latitude", "dropoff_longitude",
            ],
        },

        # Validation rules: primary keys, not-null columns, business rules
        "primary_keys": {
            "trips":           "trip_id",
            "payment_methods": "payment_id",
            "companies":       "company_id",
            "community_areas": "area_id",
            "trip_locations":  "trip_id",
        },
        "not_null_checks": {
            "trips":           ["trip_id", "taxi_id"],
            "payment_methods": ["payment_id", "payment_type"],
            "companies":       ["company_id", "company_name"],
            "community_areas": ["area_id", "area_number"],
            "trip_locations":  ["trip_id"],
        },
        "business_rules": [
            {
                "table": "trips",
                "description": "fare_amount must be >= 0",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE fare_amount < 0",
                "expect_zero": True,
            },
            {
                "table": "trips",
                "description": "trip_distance_miles must be >= 0",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE trip_distance_miles < 0",
                "expect_zero": True,
            },
        ],

        # Smoke tests for Stage 5 cutover
        "smoke_tests": [
            {
                "table": "trips",
                "description": "trips table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "payment_methods",
                "description": "payment_methods table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "companies",
                "description": "companies table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "community_areas",
                "description": "community_areas table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "trip_locations",
                "description": "trip_locations table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
        ],

        # PII detection rules for the custom regex/keyword-based detector
        "pii_rules": {
            "email": {
                "regex": r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}",
                "keywords": ["email", "e-mail"]
            },
            "phone": {
                "regex": r"\\+?\\d[\\d\\s-]{8,}\\d",
                "keywords": ["phone", "mobile", "telephone", "contact"]
            },
            "postcode_uk": {
                "regex": r"([Gg][Ii][Rr] 0[Aa]{2})|((([A-Za-z][0-9]{1,2})|(([A-Za-z][A-Ha-hJ-Yj-y][0-9]{1,2})|(([A-Za-z][0-9][A-Za-z])|([A-Za-z][A-Ha-hJ-Yj-y][0-9][A-Za-z]?))))\\s?[0-9][A-Za-z]{2})",
                "keywords": ["postcode", "zipcode"]
            },
            "name": {
                "keywords": ["name", "forename", "surname", "first_name", "last_name", "driver", "officer", "company_name"]
            },
            "address": {
                "keywords": ["address", "street", "road", "avenue", "line1", "line2", "post_town"]
            }
        },
    },

    # =========================================================================
    # 2. UK ROAD SAFETY DATA — STATS19
    # Source : Department for Transport, GOV.UK
    # URL    : https://www.gov.uk/government/statistical-data-sets/road-safety-open-data
    # Scale  : ~140K collisions/year × 3 tables; full dataset ~6M rows (1979–2024)
    # Licence: Open Government Licence v3.0
    # =========================================================================
    "stats19": {
        "display_name": "UK Road Safety Data — STATS19 (Department for Transport)",
        "db_name":      "stats19_legacy",
        "sf_schema":   "stats19_migrated",
        "migration_model": "Trickle (year-by-year incremental)",

        "schema_map": {
            "collisions": {
                "collision_index":            ("collision_index",          "STRING",    "identity"),
                "collision_year":             ("collision_year",           "INTEGER",   "to_int"),
                "collision_ref_no":        ("collision_ref_no",      "STRING",    "identity"),
                "location_easting_osgr":     ("location_easting",       "FLOAT64",   "to_float"),
                "location_northing_osgr":    ("location_northing",      "FLOAT64",   "to_float"),
                "longitude":                 ("longitude",               "FLOAT64",   "to_float"),
                "latitude":                  ("latitude",                "FLOAT64",   "to_float"),
                "police_force":              ("police_force",            "STRING",    "identity"),
                "collision_severity":         ("collision_severity",       "INTEGER",   "to_int"),
                "number_of_vehicles":        ("number_of_vehicles",      "INTEGER",   "to_int"),
                "number_of_casualties":      ("number_of_casualties",    "INTEGER",   "to_int"),
                "date":                      ("collision_date",          "DATE",      "parse_date"),
                "day_of_week":               ("day_of_week",             "INTEGER",   "to_int"),
                "time":                      ("collision_time",          "STRING",    "identity"),
                "local_authority_district":  ("local_authority_district","STRING",    "identity"),
                "local_authority_ons_district": ("ons_district",         "STRING",    "identity"),
                "local_authority_highway":   ("local_authority_highway", "STRING",    "identity"),
                "first_road_class":          ("first_road_class",        "INTEGER",   "to_int"),
                "first_road_number":         ("first_road_number",       "INTEGER",   "to_int"),
                "road_type":                 ("road_type",               "INTEGER",   "to_int"),
                "speed_limit":               ("speed_limit",             "INTEGER",   "to_int"),
                "junction_detail":           ("junction_detail",         "INTEGER",   "to_int"),
                "junction_control":          ("junction_control",        "INTEGER",   "to_int"),
                "second_road_class":         ("second_road_class",       "INTEGER",   "to_int"),
                "second_road_number":        ("second_road_number",      "INTEGER",   "to_int"),
                "pedestrian_crossing_human_control": ("ped_crossing_human", "INTEGER","to_int"),
                "pedestrian_crossing_physical_facilities": ("ped_crossing_physical","INTEGER","to_int"),
                "light_conditions":          ("light_conditions",        "INTEGER",   "to_int"),
                "weather_conditions":        ("weather_conditions",      "INTEGER",   "to_int"),
                "road_surface_conditions":   ("road_surface_conditions", "INTEGER",   "to_int"),
                "special_conditions_at_site":("special_conditions",      "INTEGER",   "to_int"),
                "carriageway_hazards":       ("carriageway_hazards",     "INTEGER",   "to_int"),
                "urban_or_rural_area":       ("urban_or_rural",          "INTEGER",   "to_int"),
                "did_police_officer_attend_scene_of_accident": ("police_attended","INTEGER","to_int"),
                "trunk_road_flag":           ("trunk_road_flag",         "INTEGER",   "to_int"),
                "lsoa_of_accident_location": ("lsoa_code",               "STRING",    "identity"),
                "local_authority_highway_current": ("local_authority_highway_current", "STRING", "identity"),
            },
            "vehicles": {
                "collision_index":            ("collision_index",          "STRING",    "identity"),
                "collision_year":             ("collision_year",           "INTEGER",   "to_int"),
                "collision_ref_no":        ("collision_ref_no",      "STRING",    "identity"),
                "vehicle_reference":         ("vehicle_reference",       "INTEGER",   "to_int"),
                "vehicle_type":              ("vehicle_type",            "INTEGER",   "to_int"),
                "towing_and_articulation":   ("towing_articulation",     "INTEGER",   "to_int"),
                "vehicle_manoeuvre":         ("vehicle_manoeuvre",       "INTEGER",   "to_int"),
                "vehicle_direction_from":    ("direction_from",          "INTEGER",   "to_int"),
                "vehicle_direction_to":      ("direction_to",            "INTEGER",   "to_int"),
                "vehicle_location_restricted_lane": ("restricted_lane",  "INTEGER",   "to_int"),
                "junction_location":         ("junction_location",       "INTEGER",   "to_int"),
                "skidding_and_overturning":  ("skidding_overturning",    "INTEGER",   "to_int"),
                "hit_object_in_carriageway": ("hit_object_carriageway",  "INTEGER",   "to_int"),
                "vehicle_leaving_carriageway": ("leaving_carriageway",   "INTEGER",   "to_int"),
                "hit_object_off_carriageway":("hit_object_off",          "INTEGER",   "to_int"),
                "first_point_of_impact":     ("first_point_impact",      "INTEGER",   "to_int"),
                "vehicle_left_hand_drive":   ("left_hand_drive",         "INTEGER",   "to_int"),
                "journey_purpose_of_driver": ("journey_purpose",         "INTEGER",   "to_int"),
                "sex_of_driver":             ("sex_of_driver",           "INTEGER",   "to_int"),
                "age_of_driver":             ("age_of_driver",           "INTEGER",   "to_int"),
                "age_band_of_driver":        ("age_band_driver",         "INTEGER",   "to_int"),
                "engine_capacity_cc":        ("engine_capacity_cc",      "INTEGER",   "to_int"),
                "propulsion_code":           ("propulsion_code",         "INTEGER",   "to_int"),
                "age_of_vehicle":            ("age_of_vehicle",          "INTEGER",   "to_int"),
                "generic_make_model":        ("vehicle_make_model",      "STRING",    "identity"),
                "driver_imd_decile":         ("driver_imd_decile",       "INTEGER",   "to_int"),
                "driver_home_area_type":     ("driver_home_area",        "INTEGER",   "to_int"),
                "vehicle_imd_decile":        ("vehicle_imd_decile",      "INTEGER",   "to_int"),
                "vehicle_manoeuvre_historic": ("vehicle_manoeuvre_historic", "INTEGER", "to_int"),
            },
            "casualties": {
                "collision_index":            ("collision_index",          "STRING",    "identity"),
                "collision_year":             ("collision_year",           "INTEGER",   "to_int"),
                "collision_ref_no":        ("collision_ref_no",      "STRING",    "identity"),
                "vehicle_reference":         ("vehicle_reference",       "INTEGER",   "to_int"),
                "casualty_reference":        ("casualty_reference",      "INTEGER",   "to_int"),
                "casualty_class":            ("casualty_class",          "INTEGER",   "to_int"),
                "sex_of_casualty":           ("sex_of_casualty",         "INTEGER",   "to_int"),
                "age_of_casualty":           ("age_of_casualty",         "INTEGER",   "to_int"),
                "age_band_of_casualty":      ("age_band_casualty",       "INTEGER",   "to_int"),
                "casualty_severity":         ("casualty_severity",       "INTEGER",   "to_int"),
                "pedestrian_location":       ("pedestrian_location",     "INTEGER",   "to_int"),
                "pedestrian_movement":       ("pedestrian_movement",     "INTEGER",   "to_int"),
                "car_passenger":             ("car_passenger",           "INTEGER",   "to_int"),
                "bus_or_coach_passenger":    ("bus_coach_passenger",     "INTEGER",   "to_int"),
                "pedestrian_road_maintenance_worker": ("road_maint_worker","INTEGER", "to_int"),
                "casualty_type":             ("casualty_type",           "INTEGER",   "to_int"),
                "casualty_home_area_type":   ("casualty_home_area",      "INTEGER",   "to_int"),
                "casualty_imd_decile":       ("casualty_imd_decile",     "INTEGER",   "to_int"),
                "lsoa_of_casualty":          ("lsoa_of_casualty",        "STRING",    "identity"),
            },
        },

        "ai_matching_targets": {
            "collisions": [
                "collision_index", "collision_year", "collision_ref_no",
                "location_easting", "location_northing", "longitude", "latitude",
                "police_force", "collision_severity", "number_of_vehicles",
                "number_of_casualties", "collision_date", "day_of_week",
                "collision_time", "local_authority_district", "ons_district",
                "local_authority_highway", "first_road_class", "first_road_number",
                "road_type", "speed_limit", "junction_detail", "junction_control",
                "second_road_class", "second_road_number", "ped_crossing_human",
                "ped_crossing_physical", "light_conditions", "weather_conditions",
                "road_surface_conditions", "special_conditions", "carriageway_hazards",
                "urban_or_rural", "police_attended", "trunk_road_flag", "lsoa_code",
            ],
            "vehicles": [
                "collision_index", "collision_year", "collision_ref_no",
                "vehicle_reference", "vehicle_type", "towing_articulation",
                "vehicle_manoeuvre", "direction_from", "direction_to",
                "restricted_lane", "junction_location", "skidding_overturning",
                "hit_object_carriageway", "leaving_carriageway", "hit_object_off",
                "first_point_impact", "left_hand_drive", "journey_purpose",
                "sex_of_driver", "age_of_driver", "age_band_driver",
                "engine_capacity_cc", "propulsion_code", "age_of_vehicle",
                "vehicle_make_model", "driver_imd_decile", "driver_home_area",
                "vehicle_imd_decile",
            ],
            "casualties": [
                "collision_index", "collision_year", "collision_ref_no",
                "vehicle_reference", "casualty_reference", "casualty_class",
                "sex_of_casualty", "age_of_casualty", "age_band_casualty",
                "casualty_severity", "pedestrian_location", "pedestrian_movement",
                "car_passenger", "bus_coach_passenger", "road_maint_worker",
                "casualty_type", "casualty_home_area", "casualty_imd_decile",
            ],
        },

        "primary_keys": {
            "collisions": "collision_index",
            "vehicles":   "vehicle_reference",
            "casualties": "casualty_reference",
        },
        "not_null_checks": {
            "collisions": ["collision_index", "collision_year", "collision_severity"],
            "vehicles":   ["collision_index", "vehicle_reference"],
            "casualties": ["collision_index", "casualty_reference", "casualty_severity"],
        },
        "business_rules": [
            {
                "table": "collisions",
                "description": "collision_severity must be in [1, 2, 3] (Fatal, Serious, Slight)",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE collision_severity NOT IN (1, 2, 3)",
                "expect_zero": True,
            },
            {
                "table": "collisions",
                "description": "number_of_vehicles must be >= 1",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE number_of_vehicles < 1",
                "expect_zero": True,
            },
            {
                "table": "casualties",
                "description": "casualty_severity must be in [1, 2, 3]",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE casualty_severity NOT IN (1, 2, 3)",
                "expect_zero": True,
            },
        ],

        "smoke_tests": [
            {
                "table": "collisions",
                "description": "collisions table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "vehicles",
                "description": "vehicles table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "casualties",
                "description": "casualties table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "collisions",
                "description": "No fatal collisions with zero vehicles",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE collision_severity = 1 AND number_of_vehicles = 0",
                "expect_gt_zero": False,
            },
        ],

        "pii_rules": {
            "name": {"keywords": ["driver"]},
            "address": {"keywords": ["location", "lsoa_code"]}
        },
    },

    # =========================================================================
    # 3. NHS ENGLAND PRESCRIBING DATA (EPD)
    # Source : NHS Business Services Authority (NHSBSA)
    # URL    : https://www.nhsbsa.nhs.uk/prescription-data/prescribing-data/english-prescribing-data-epd
    # Scale  : ~10M rows/month; cumulative ~1.2B rows since 2014
    # Licence: Open Government Licence v3.0
    # =========================================================================
    # Replaces: nhs_epd (NHS English Prescribing Data) which was retired
    # =========================================================================
    "nhs_pca": {
        "display_name": "NHS Prescription Cost Analysis (PCA) Monthly Data (NHSBSA)",
        "db_name":      "nhs_pca_legacy",
        "sf_schema":   "nhs_pca_migrated",
        "migration_model": "Trickle (month-by-month incremental)",

        "schema_map": {
            "pca_costs": {
                "YEAR_MONTH":                   ("year_month",                  "STRING",   "identity"),
                "REGION_NAME":                  ("region_name",                 "STRING",   "upper_case"),
                "REGION_CODE":                  ("region_code",                 "STRING",   "identity"),
                "ICB_NAME":                     ("icb_name",                    "STRING",   "upper_case"),
                "ICB_CODE":                     ("icb_code",                    "STRING",   "identity"),
                "DISPENSER_ACCOUNT_TYPE":       ("dispenser_account_type",      "STRING",   "identity"),
                "BNF_PRESENTATION_CODE":        ("bnf_presentation_code",       "STRING",   "identity"),
                "BNF_PRESENTATION_NAME":        ("bnf_presentation_name",       "STRING",   "identity"),
                "SNOMED_CODE":                  ("snomed_code",                 "STRING",   "identity"),
                "SUPPLIER_NAME":                ("supplier_name",               "STRING",   "upper_case"),
                "UNIT_OF_MEASURE":              ("unit_of_measure",             "STRING",   "identity"),
                "GENERIC_BNF_EQUIVALENT_CODE":  ("generic_bnf_equivalent_code", "STRING",   "identity"),
                "GENERIC_BNF_EQUIVALENT_NAME":  ("generic_bnf_equivalent_name", "STRING",   "identity"),
                "BNF_CHEMICAL_SUBSTANCE_CODE":  ("bnf_chemical_substance_code", "STRING",   "identity"),
                "BNF_CHEMICAL_SUBSTANCE":       ("bnf_chemical_substance",      "STRING",   "identity"),
                "BNF_PARAGRAPH_CODE":           ("bnf_paragraph_code",          "STRING",   "identity"),
                "BNF_PARAGRAPH":                ("bnf_paragraph",               "STRING",   "identity"),
                "BNF_SECTION_CODE":             ("bnf_section_code",            "STRING",   "identity"),
                "BNF_SECTION":                  ("bnf_section",                 "STRING",   "identity"),
                "BNF_CHAPTER_CODE":             ("bnf_chapter_code",            "STRING",   "identity"),
                "BNF_CHAPTER":                  ("bnf_chapter",                 "STRING",   "identity"),
                "PREP_CLASS":                   ("prep_class",                  "STRING",   "identity"),
                "PRESCRIBED_PREP_CLASS":        ("prescribed_prep_class",       "STRING",   "identity"),
                "ITEMS":                        ("items",                       "INTEGER",  "to_int"),
                "TOTAL_QUANTITY":               ("total_quantity",              "FLOAT64",  "to_float"),
                "NIC":                          ("net_ingredient_cost",         "FLOAT64",  "to_float"),
                "PHARMACY_ADVANCED_SERVICE":    ("pharmacy_advanced_service",   "STRING",   "identity"),
            },
            "bnf_hierarchy": {
                "BNF_CHEMICAL_SUBSTANCE_CODE":  ("bnf_chemical_substance_code", "STRING",   "identity"),
                "BNF_CHEMICAL_SUBSTANCE":       ("bnf_chemical_substance",      "STRING",   "identity"),
                "BNF_PARAGRAPH_CODE":           ("bnf_paragraph_code",          "STRING",   "identity"),
                "BNF_PARAGRAPH":                ("bnf_paragraph",               "STRING",   "identity"),
                "BNF_SECTION_CODE":             ("bnf_section_code",            "STRING",   "identity"),
                "BNF_SECTION":                  ("bnf_section",                 "STRING",   "identity"),
                "BNF_CHAPTER_CODE":             ("bnf_chapter_code",            "STRING",   "identity"),
                "BNF_CHAPTER":                  ("bnf_chapter",                 "STRING",   "identity"),
            },
            "icb_regions": {
                "ICB_CODE":     ("icb_code",     "STRING",  "identity"),
                "ICB_NAME":     ("icb_name",     "STRING",  "upper_case"),
                "REGION_CODE":  ("region_code",  "STRING",  "identity"),
                "REGION_NAME":  ("region_name",  "STRING",  "upper_case"),
            },
        },

        "ai_matching_targets": {
            "pca_costs": [
                "year_month", "region_name", "region_code",
                "icb_name", "icb_code", "dispenser_account_type",
                "bnf_presentation_code", "bnf_presentation_name",
                "snomed_code", "supplier_name", "unit_of_measure",
                "generic_bnf_equivalent_code", "generic_bnf_equivalent_name",
                "bnf_chemical_substance_code", "bnf_chemical_substance",
                "bnf_paragraph_code", "bnf_paragraph",
                "bnf_section_code", "bnf_section",
                "bnf_chapter_code", "bnf_chapter",
                "prep_class", "prescribed_prep_class",
                "items", "total_quantity", "net_ingredient_cost",
                "pharmacy_advanced_service",
            ],
            "bnf_hierarchy": [
                "bnf_chemical_substance_code", "bnf_chemical_substance",
                "bnf_paragraph_code", "bnf_paragraph",
                "bnf_section_code", "bnf_section",
                "bnf_chapter_code", "bnf_chapter",
            ],
            "icb_regions": [
                "icb_code", "icb_name", "region_code", "region_name",
            ],
        },

        "primary_keys": {
            "pca_costs":     None,   # Composite: YEAR_MONTH + ICB_CODE + BNF_PRESENTATION_CODE
            "bnf_hierarchy": "bnf_chemical_substance_code",
            "icb_regions":   "icb_code",
        },
        "not_null_checks": {
            "pca_costs":     ["year_month", "icb_code", "bnf_presentation_code", "items"],
            "bnf_hierarchy": ["bnf_chemical_substance_code", "bnf_chemical_substance"],
            "icb_regions":   ["icb_code", "icb_name"],
        },
        "business_rules": [
            {
                "table": "pca_costs",
                "description": "items must be > 0",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE items <= 0",
                "expect_zero": True,
            },
            {
                "table": "pca_costs",
                "description": "net_ingredient_cost must be >= 0",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE net_ingredient_cost < 0",
                "expect_zero": True,
            },
            {
                "table": "pca_costs",
                "description": "total_quantity must be >= 0",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE total_quantity < 0",
                "expect_zero": True,
            },
        ],

        "smoke_tests": [
            {
                "table": "pca_costs",
                "description": "pca_costs table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "bnf_hierarchy",
                "description": "bnf_hierarchy table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "icb_regions",
                "description": "icb_regions table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "pca_costs",
                "description": "No negative net_ingredient_cost values",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE net_ingredient_cost < 0",
                "expect_gt_zero": False,
            },
            {
                "table": "pca_costs",
                "description": "All rows have a valid icb_code",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE icb_code IS NULL OR icb_code = ''",
                "expect_gt_zero": False,
            },
        ],

        "pii_rules": {
            "name": {"keywords": ["supplier_name"]},
        },
    },

    # =========================================================================
    # 4. COMPANIES HOUSE FREE COMPANY DATA PRODUCT  (enterprise-scale)
    # Source : Companies House (UK Government Executive Agency)
    # URL    : https://download.companieshouse.gov.uk/
    # Scale  : ~5.5M live companies + ~30M officers/PSC = ~35M+ rows
    # Licence: Open Government Licence v3.0
    # =========================================================================
    "companies_house": {
        "display_name": "Companies House Free Company Data Product (UK Government)",
        "db_name":      "companies_house_legacy",
        "sf_schema":   "companies_house_migrated",
        "migration_model": "Trickle (monthly snapshot + daily delta CDC)",

        "schema_map": {
            "companies": {
                "CompanyName":                  ("company_name",            "STRING",    "upper_case"),
                "CompanyNumber":                ("company_number",          "STRING",    "identity"),
                "RegAddress.CareOf":            ("reg_address_care_of",     "STRING",    "identity"),
                "RegAddress.POBox":             ("reg_address_po_box",      "STRING",    "identity"),
                "RegAddress.AddressLine1":      ("reg_address_line1",       "STRING",    "upper_case"),
                "RegAddress.AddressLine2":      ("reg_address_line2",       "STRING",    "upper_case"),
                "RegAddress.PostTown":          ("reg_address_post_town",   "STRING",    "upper_case"),
                "RegAddress.County":            ("reg_address_county",      "STRING",    "upper_case"),
                "RegAddress.Country":           ("reg_address_country",     "STRING",    "upper_case"),
                "RegAddress.PostCode":          ("reg_address_postcode",    "STRING",    "upper_case"),
                "CompanyCategory":              ("company_category",        "STRING",    "identity"),
                "CompanyStatus":                ("company_status",          "STRING",    "identity"),
                "CountryOfOrigin":              ("country_of_origin",       "STRING",    "identity"),
                "DissolutionDate":              ("dissolution_date",        "DATE",      "parse_date"),
                "IncorporationDate":            ("incorporation_date",      "DATE",      "parse_date"),
                "Accounts.AccountRefDay":       ("accounts_ref_day",        "INTEGER",   "to_int"),
                "Accounts.AccountRefMonth":     ("accounts_ref_month",      "INTEGER",   "to_int"),
                "Accounts.NextDueDate":         ("accounts_next_due",       "DATE",      "parse_date"),
                "Accounts.LastMadeUpDate":      ("accounts_last_made_up",   "DATE",      "parse_date"),
                "Accounts.AccountCategory":     ("accounts_category",       "STRING",    "identity"),
                "Returns.NextDueDate":          ("returns_next_due",        "DATE",      "parse_date"),
                "Returns.LastMadeUpDate":       ("returns_last_made_up",    "DATE",      "parse_date"),
                "Mortgages.NumMortCharges":     ("num_mort_charges",        "INTEGER",   "to_int"),
                "Mortgages.NumMortOutstanding": ("num_mort_outstanding",    "INTEGER",   "to_int"),
                "Mortgages.NumMortPartSatisfied":("num_mort_part_satisfied","INTEGER",   "to_int"),
                "Mortgages.NumMortSatisfied":   ("num_mort_satisfied",      "INTEGER",   "to_int"),
                "SICCode.SicText_1":            ("sic_code_1",              "STRING",    "identity"),
                "SICCode.SicText_2":            ("sic_code_2",              "STRING",    "identity"),
                "SICCode.SicText_3":            ("sic_code_3",              "STRING",    "identity"),
                "SICCode.SicText_4":            ("sic_code_4",              "STRING",    "identity"),
                "LimitedPartnerships.NumGenPartners": ("num_gen_partners",  "INTEGER",   "to_int"),
                "LimitedPartnerships.NumLimPartners": ("num_lim_partners",  "INTEGER",   "to_int"),
                "URI":                          ("companies_house_uri",     "STRING",    "identity"),
                "PreviousName_1.CONDATE":       ("prev_name_1_date",        "DATE",      "parse_date"),
                "PreviousName_1.CompanyName":   ("prev_name_1",             "STRING",    "identity"),
                "PreviousName_2.CONDATE":       ("prev_name_2_date",        "DATE",      "parse_date"),
                "PreviousName_2.CompanyName":   ("prev_name_2",             "STRING",    "identity"),
                "ConfStmtNextDueDate":          ("conf_stmt_next_due",      "DATE",      "parse_date"),
                "ConfStmtLastMadeUpDate":       ("conf_stmt_last_made_up",  "DATE",      "parse_date"),
            },
        },

        "ai_matching_targets": {
            "companies": [
                "company_name", "company_number",
                "reg_address_care_of", "reg_address_po_box",
                "reg_address_line1", "reg_address_line2",
                "reg_address_post_town", "reg_address_county",
                "reg_address_country", "reg_address_postcode",
                "company_category", "company_status", "country_of_origin",
                "dissolution_date", "incorporation_date",
                "accounts_ref_day", "accounts_ref_month",
                "accounts_next_due", "accounts_last_made_up", "accounts_category",
                "returns_next_due", "returns_last_made_up",
                "num_mort_charges", "num_mort_outstanding",
                "num_mort_part_satisfied", "num_mort_satisfied",
                "sic_code_1", "sic_code_2", "sic_code_3", "sic_code_4",
                "num_gen_partners", "num_lim_partners",
                "companies_house_uri",
                "prev_name_1_date", "prev_name_1",
                "prev_name_2_date", "prev_name_2",
                "conf_stmt_next_due", "conf_stmt_last_made_up",
            ],
        },

        "primary_keys": {
            "companies": "company_number",
        },
        "not_null_checks": {
            "companies": ["company_number", "company_name", "incorporation_date"],
        },
        "business_rules": [
            {
                "table": "companies",
                "description": "company_status must be a known value",
                "sql": (
                    "SELECT COUNT(*) AS violations FROM {sf_table} "
                    "WHERE company_status NOT IN ("
                    "'Active', 'Dissolved', 'Liquidation', 'Administration', "
                    "'Receivership', 'Converted/Closed', 'Voluntary Arrangement', "
                    "'Insolvency Proceedings', 'Open', 'Closed')"
                ),
                "expect_zero": False,  # Some unknown codes may exist — log but don't fail
            },
            {
                "table": "companies",
                "description": "incorporation_date must not be in the future",
                "sql": "SELECT COUNT(*) AS violations FROM {sf_table} WHERE incorporation_date > CURRENT_DATE()",
                "expect_zero": True,
            },
        ],

        "smoke_tests": [
            {
                "table": "companies",
                "description": "companies table has rows",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table}",
                "expect_gt_zero": True,
            },
            {
                "table": "companies",
                "description": "No companies with future incorporation_date",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE incorporation_date > CURRENT_DATE()",
                "expect_gt_zero": False,
            },
            {
                "table": "companies",
                "description": "All companies have a company_number",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE company_number IS NULL OR company_number = ''",
                "expect_gt_zero": False,
            },
            {
                "table": "companies",
                "description": "Active companies exist in dataset",
                "sql": "SELECT COUNT(*) AS cnt FROM {sf_table} WHERE company_status = 'Active'",
                "expect_gt_zero": True,
            },
        ],

        "pii_rules": {
            "name": {"keywords": ["companyname", "previousname"]},
            "address": {"keywords": ["regaddress", "postcode", "posttown"]}
        },
    },
}


def get_dataset_config(dataset_key: str) -> dict:
    """
    Retrieve the configuration dictionary for a given dataset key.
    Raises a clear error if the key is not recognised.
    """
    if dataset_key not in DATASETS:
        valid = ", ".join(DATASETS.keys())
        raise ValueError(
            f"Unknown dataset: '{dataset_key}'. "
            f"Valid options are: {valid}"
        )
    return DATASETS[dataset_key]


def validate_gcp_config():
    """No-op: GCP is not used in this Snowflake pipeline."""
    pass


def validate_sf_config():
    """Validate the selected Snowflake authentication and target settings."""
    if SNOWFLAKE_AUTHENTICATOR not in {"keypair", "user-configured", "externalbrowser"}:
        raise EnvironmentError(
            "SNOWFLAKE_AUTHENTICATOR must be 'keypair', 'user-configured', or 'externalbrowser'."
        )
    required = {
        "SNOWFLAKE_ACCOUNT": SNOWFLAKE_ACCOUNT,
        "SNOWFLAKE_USER": SNOWFLAKE_USER,
        "SNOWFLAKE_ROLE": SNOWFLAKE_ROLE,
        "SNOWFLAKE_WAREHOUSE": SNOWFLAKE_WAREHOUSE,
        "SNOWFLAKE_DATABASE": SNOWFLAKE_DATABASE,
        "SNOWFLAKE_SCHEMA": SNOWFLAKE_SCHEMA,
    }
    if SNOWFLAKE_AUTHENTICATOR == "keypair":
        required["SNOWFLAKE_PRIVATE_KEY_FILE"] = SNOWFLAKE_PRIVATE_KEY_FILE
    elif SNOWFLAKE_AUTHENTICATOR == "user-configured":
        required["SNOWFLAKE_PASSWORD"] = SNOWFLAKE_PASSWORD
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise EnvironmentError(
            "Complete the missing Snowflake configuration values in config.py."
        )
    if SNOWFLAKE_AUTHENTICATOR == "keypair":
        private_key_path = os.path.expanduser(SNOWFLAKE_PRIVATE_KEY_FILE)
        if not os.path.isfile(private_key_path):
            raise EnvironmentError(f"Snowflake private-key file was not found: {private_key_path}")


def snowflake_connection_parameters() -> dict[str, str]:
    """Build connector parameters for the approved selected authenticator."""
    validate_sf_config()
    parameters = {
        "account": SNOWFLAKE_ACCOUNT,
        "user": SNOWFLAKE_USER,
        "role": SNOWFLAKE_ROLE,
        "warehouse": SNOWFLAKE_WAREHOUSE,
        "database": SNOWFLAKE_DATABASE,
        "schema": SNOWFLAKE_SCHEMA,
        "login_timeout": int(os.getenv("SNOWFLAKE_LOGIN_TIMEOUT", "30")),
        "network_timeout": int(os.getenv("SNOWFLAKE_NETWORK_TIMEOUT", "60")),
        "socket_timeout": int(os.getenv("SNOWFLAKE_SOCKET_TIMEOUT", "30")),
    }
    if SNOWFLAKE_AUTHENTICATOR == "keypair":
        parameters["private_key_file"] = os.path.expanduser(SNOWFLAKE_PRIVATE_KEY_FILE)
        if SNOWFLAKE_PRIVATE_KEY_FILE_PWD:
            parameters["private_key_file_pwd"] = SNOWFLAKE_PRIVATE_KEY_FILE_PWD
    elif SNOWFLAKE_AUTHENTICATOR == "externalbrowser":
        parameters["authenticator"] = "externalbrowser"
    else:
        parameters["user-configured"] = SNOWFLAKE_PASSWORD
    return parameters
