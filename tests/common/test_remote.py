import pytest

from earlybird_scout.common.remote import is_us_location


@pytest.mark.parametrize(
    "location",
    [
        "United States",
        "USA",
        "US",
        "U.S.",
        "San Francisco, CA",
        "Austin, TX",
        "Austin TX",
        "NEW YORK, NY",
        "Washington, DC",
        "Mountain View, California",
        "New York City, New York",
        "New Mexico",
        "Washington",
        "Atlanta, Georgia",
        "Georgia, USA",
        "Athens, GA",
        "San Francisco",
        "NYC",
        "Seattle",
        "Boston",
        "Austin",
        "SF Bay Area",
        "Hybrid - Chicago, IL",
        "New York, NY; London, UK",
        "London, UK | Seattle, WA",
        "Toronto, ON / New York, NY",
        "Denver, CO and Boulder, CO",
        "Portland, ME",
        "Portland, Oregon",
        "Germany or United States",
        "Melbourne, FL",
        "Paris, TX",
        "Hybrid - San Francisco, New York City, London, Berlin",
        "San Francisco, CA, Toronto, ON",
        "McLean",
        "SF",
    ],
)
def test_us_locations(location):
    assert is_us_location(location)


@pytest.mark.parametrize(
    "location",
    [
        None,
        "",
        "   ",
        "London, UK",
        "London, ON",
        "Vancouver, BC",
        "Toronto, Canada",
        "Germany, PA",
        "Berlin, Germany",
        "Mexico City, Mexico",
        "Bangalore, India",
        "Georgia",
        "Tbilisi, Georgia",
        "Remote",
        "Hybrid",
        "Paris, France",
        "Sydney, Australia",
        "EMEA",
        "work in office",
    ],
)
def test_non_us_locations(location):
    assert not is_us_location(location)


def test_state_codes_are_case_sensitive():
    assert not is_us_location("Work in office or remote")
    assert not is_us_location("Hello, me and you")
    assert is_us_location("Boise, ID")
    assert not is_us_location("Madrid, in Spain")


def test_explicit_us_overrides_foreign_words():
    assert is_us_location("Toronto, Canada or United States")
    assert not is_us_location("Canada")


def test_foreign_city_with_us_lookalike_needs_state_code():
    assert not is_us_location("Melbourne")
    assert not is_us_location("Paris, France")
    assert not is_us_location("Sydney, NSW")


def test_foreign_title_restrictions():
    from earlybird_scout.common.remote import title_restricts_to_non_us

    for region in (
        "LATAM",
        "EMEA",
        "APAC",
        "Europe",
        "UK",
        "Canada",
        "India",
        "Mexico",
        "Brazil",
        "Latin America",
    ):
        assert title_restricts_to_non_us(f"Senior Data Engineer, {region}")
    for title in (
        "Data Engineer, US",
        "Data Engineer, New Mexico",
        "Internal Systems Engineer",
    ):
        assert not title_restricts_to_non_us(title)


def test_title_veto_spares_titles_that_include_the_us():
    from earlybird_scout.common.remote import title_restricts_to_non_us

    for title in (
        "AI Research Scientist: AEC. Remote US or Canada",
        "Software Engineer - Remote (US & Canada)",
        "Residential Account Manager - New England (Remote)",
        "Data Engineer (USA/Canada)",
    ):
        assert not title_restricts_to_non_us(title), title
    assert title_restricts_to_non_us("Data Engineer, LATAM")
    assert title_restricts_to_non_us("Engineer - Remote Canada")


FOREIGN = [
    "Calgary, Alberta", "Mississauga, Ontario", "Winnipeg, Manitoba",
    "Burnaby, British Columbia", "Remote, Ontario", "Ontario - Remote",
    "Remote - Ontario OR British Columbia", "Québec, Qc", "Montréal - Remote",
    "Warsaw", "Bulgaria", "Bogota", "Bogotá, Colombia", "Munich", "Lithuania",
    "São Paulo", "Sao Paulo, Brazil", "Kyiv", "Manila", "Serbia", "Bucharest",
    "North Macedonia", "Slovakia", "Slovenia", "Croatia", "Armenia", "Estonia",
    "Latvia", "Riga", "Tallinn", "Vilnius", "Sofia", "Minsk", "Belarus", "Moldova",
    "Dominican Republic", "Santo Domingo", "Guatemala", "Honduras", "Nicaragua",
    "Ecuador", "Bolivia", "Uruguay", "Buenos Aires", "Stockholm", "Deutschland",
    "Remote - MX", "Panama", "Lebanon", "Dublin", "Birmingham", "Valencia", "Peru",
    "Poland", "Tbilisi", "Batumi", "Kutaisi", "San Jose, Costa Rica",
    "Bangalore, IN", "Hyderabad, IN", "Pune, IN", "Berlin, DE", "Sydney",
    "Boston, UK", "Durham, England, United Kingdom", "Dublin OR London",
]
US = [
    "Ontario, CA", "Ontario, OR", "Remote (Toronto or NYC)",
    "Remote - Austin or Toronto", "Remote - Chicago or London", "Panama City, FL",
    "Lebanon, NH", "Dublin, OH", "Birmingham, AL", "Valencia, CA", "Peru, IN",
    "Warsaw, IN", "SF, London", "San Francisco, CA, Toronto, ON",
    "Indianapolis, IN", "Portland, OR", "Portland, OR 97201", "Austin TX",
    "Atlanta, Georgia", "Dublin, Georgia", "Dublin Virginia", "Fort Wayne IN",
    "Corvallis OR", "Remote - OR", "La Cañada Flintridge, CA", "Poland, OH",
]
NEUTRAL = [
    None, "", "Remote", "Anywhere", "Georgia", "NAMER", "AMER", "AMER; UK",
    "us or canada", "Remote (UK, us)", "Americas", "North America",
    "Remote - Europe, Americas",
]


@pytest.mark.parametrize("location", FOREIGN)
def test_foreign_locations_restrict(location):
    from earlybird_scout.common.remote import location_restricts_to_non_us

    assert location_restricts_to_non_us(location)
    assert not is_us_location(location)


@pytest.mark.parametrize("location", US)
def test_us_lookalikes_and_or_lists_are_us(location):
    from earlybird_scout.common.remote import location_restricts_to_non_us

    assert is_us_location(location)
    assert not location_restricts_to_non_us(location)


@pytest.mark.parametrize("location", NEUTRAL)
def test_neutral_locations_do_not_restrict(location):
    from earlybird_scout.common.remote import location_restricts_to_non_us

    assert not location_restricts_to_non_us(location)
