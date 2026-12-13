# ATS providers whose postings the matcher considers.
MATCHER_APPLICATION_PROVIDERS = ("greenhouse", "lever", "ashby")

# Normal runs ignore postings first published more than N days ago. Postings
# without date_posted are never matched.
MAX_JOB_AGE_DAYS = 30

# A search never gets a second match for a posting with the same company and
# title as a match it already received in the last N days.
DEDUP_WINDOW_DAYS = 30

# Age limit for ATS board postings, kept equal to MAX_JOB_AGE_DAYS to avoid stale jobs.
BOARD_MAX_JOB_AGE_DAYS = 30

# Boards that repost other companies' jobs; the matcher skips them (compared
# against lowercased company_name and ats_board_token).
AGGREGATOR_COMPANIES = {"jobgether", "true-talent-solutions-partners"}

LEVEL_INTERNSHIP = "internship"
LEVEL_ENTRY = "entry level"
LEVEL_MID = "mid level"
LEVEL_SENIOR = "senior level"

# Keyword lists for job levels. Matched against the normalized title with word
# boundaries, so "intern" never matches "Internal" and "mid" never matches
# "Midwest".
INTERNSHIP_KEYWORDS = ["intern", "internship"]
ENTRY_LEVEL_KEYWORDS = ["junior", "jr", "graduate", "entry level"]
MID_LEVEL_KEYWORDS = ["mid", "mid level", "associate"]
# Includes manager-of-managers style roles (director, head of, vp) which are
# senior signals and must never fall through to entry/mid.
SENIOR_LEVEL_KEYWORDS = [
    "senior",
    "sr",
    "staff",
    "principal",
    "lead",
    "director",
    "head of",
    "vp",
]
# Extra senior signals matched on the title but never ignored as title words
# ("manager" alone must still count when a search asks for it).
SENIOR_TITLE_PHRASES = ["engineering manager"]

# Campus/new-grad hiring signals. They mark a title as entry level, so
# searches that exclude entry/intern stop seeing campus roles, while
# searches without level settings are unaffected. Deliberately NOT part
# of TITLE_LEVEL_WORDS: these words stay significant for title matching.
CAMPUS_KEYWORDS = ["new grad", "graduate", "university", "campus", "early career"]

# Title matching -----------------------------------------------------------

# Common title abbreviations expanded during normalization so "Sr. SWE" and
# "senior software engineer" normalize identically.
TITLE_ABBREVIATIONS = {
    "sr": "senior",
    "jr": "junior",
    "eng": "engineer",
    "mgr": "manager",
    "swe": "software engineer",
    "dev": "developer",
    "sw": "software",
}

# Word stems applied to both sides of title matching, so "Software Engineering
# Manager" is seen as "software engineer manager".
TITLE_STEMS = {"engineering": "engineer"}

# Directed synonyms: a search whose significant words equal the key also
# matches job titles containing any listed phrase contiguously (separator and
# plural variants like "back-end" / "fullstack" are tolerated). Not
# symmetric: "backend engineer" searches do not receive generic "software
# engineer" jobs. List each phrase once. Add a synonym by appending to a list. Deliberately
# omitted: "application engineer" (hits "Applications/Field Engineer" hardware
# roles) and "analytics engineer".
TITLE_SYNONYMS = {
    "software engineer": [
        "software developer",
        "software development engineer",
        "sde",
        "backend engineer",
        "backend developer",
        "full stack engineer",
        "full stack developer",
    ],
    "software developer": [
        "software engineer",
        "software development engineer",
        "backend engineer",
        "full stack developer",
    ],
    "data engineer": ["etl engineer", "elt engineer", "etl developer", "data developer"],
    "frontend engineer": ["frontend developer", "ui engineer"],
    "machine learning engineer": ["ml engineer"],
}

# Ignored when extracting the significant words of a search title.
TITLE_STOPWORDS = {
    "a", "an", "the", "of", "and", "or", "for", "to", "in", "at", "on", "with",
    # Roman-numeral level markers ("Software Engineer II")
    "i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x",
}

# Level words never count toward title matching: "Senior Software Engineer"
# must match a "software engineer" search and vice versa.
TITLE_LEVEL_WORDS = {
    word
    for keywords in (
        INTERNSHIP_KEYWORDS,
        ENTRY_LEVEL_KEYWORDS,
        MID_LEVEL_KEYWORDS,
        SENIOR_LEVEL_KEYWORDS,
    )
    for keyword in keywords
    for word in keyword.split()
}


METROS = {
    "bay_area": {
        "name": "SF Bay Area",
        "states": ("ca",),
        "aliases": (
            "San Francisco",
            "SF",
            "South San Francisco",
            "Oakland",
            "Berkeley",
            "Emeryville",
            "San Mateo",
            "Foster City",
            "Redwood City",
            "Menlo Park",
            "Palo Alto",
            "Mountain View",
            "Sunnyvale",
            "Santa Clara",
            "San Jose",
            "Cupertino",
            "Milpitas",
            "Fremont",
            "San Bruno",
            "Burlingame",
            "Bay Area",
            "SF Bay Area",
            "Silicon Valley",
        ),
    },
    "nyc": {
        "name": "New York City",
        "states": ("ny", "nj"),
        "aliases": (
            "New York",
            "New York City",
            "NYC",
            "Manhattan",
            "Brooklyn",
            "Queens",
            "Jersey City",
            "Hoboken",
        ),
    },
    "seattle": {
        "name": "Seattle / Bellevue",
        "states": ("wa",),
        "aliases": (
            "Seattle",
            "Bellevue",
            "Redmond",
            "Kirkland",
            "Bothell",
        ),
    },
    "austin": {
        "name": "Austin",
        "states": ("tx",),
        "aliases": (
            "Austin",
            "Round Rock",
            "Cedar Park",
            "Pflugerville",
        ),
    },
    "boston": {
        "name": "Boston",
        "states": ("ma",),
        "aliases": (
            "Boston",
            "Cambridge",
            "Somerville",
            "Waltham",
            "Brookline",
        ),
    },
    "los_angeles": {
        "name": "Los Angeles",
        "states": ("ca",),
        "aliases": (
            "Los Angeles",
            "Santa Monica",
            "Culver City",
            "Burbank",
            "Pasadena",
        ),
    },
    "chicago": {
        "name": "Chicago",
        "states": ("il",),
        "aliases": (
            "Chicago",
            "Evanston",
            "Oak Brook",
            "Schaumburg",
        ),
    },
    "washington_dc": {
        "name": "Washington, DC",
        "states": ("dc", "va", "md"),
        "aliases": (
            "Washington DC",
            "Washington, DC",
            "Washington D.C.",
            "Arlington",
            "Alexandria",
            "Bethesda",
            "Reston",
            "McLean",
        ),
    },
    "denver": {
        "name": "Denver",
        "states": ("co",),
        "aliases": (
            "Denver",
            "Boulder",
            "Aurora",
            "Broomfield",
            "Lakewood",
        ),
    },
}
