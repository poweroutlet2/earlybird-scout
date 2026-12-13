from earlybird_scout.ingestion.salary import (
    SalaryExtraction,
    annualize,
    extract_annualized_usd,
    extract_salary,
    to_plain_text,
)


def _sal(text):
    return extract_salary(text)


class TestRangeFormats:
    def test_dollar_range_with_commas(self):
        assert _sal("We offer $120,000 - $150,000 for this role.") == SalaryExtraction(
            120000, 150000, "USD", "yearly"
        )

    def test_k_suffix_range(self):
        assert _sal("Compensation: $120k-$150k") == SalaryExtraction(
            120000, 150000, "USD", "yearly"
        )

    def test_en_dash(self):
        assert _sal("salary $120,000 – $150,000") == SalaryExtraction(
            120000, 150000, "USD", "yearly"
        )

    def test_em_dash_with_k(self):
        assert _sal("salary $120k—$150k") == SalaryExtraction(
            120000, 150000, "USD", "yearly"
        )

    def test_to_separator(self):
        assert _sal("base salary range is $100,000 to $125,000") == SalaryExtraction(
            100000, 125000, "USD", "yearly"
        )

    def test_symbol_only_on_first_number(self):
        assert _sal("Pay range: $100,000 - 125,000 per year") == SalaryExtraction(
            100000, 125000, "USD", "yearly"
        )

    def test_usd_code_prefix(self):
        assert _sal("USD 120,000 to 150,000 per year") == SalaryExtraction(
            120000, 150000, "USD", "yearly"
        )

    def test_pay_range_anchor(self):
        assert _sal("pay range: $75,000-$85,000") == SalaryExtraction(
            75000, 85000, "USD", "yearly"
        )

    def test_compensation_anchor(self):
        assert _sal(
            "compensation for this role is $90,000 - $110,000 per year"
        ) == SalaryExtraction(90000, 110000, "USD", "yearly")

    def test_currency_code_suffix(self):
        assert _sal("salary $110,700 - $184,500 (USD)") == SalaryExtraction(
            110700, 184500, "USD", "yearly"
        )

    def test_bare_numbers_with_period(self):
        assert _sal("The range is 120,000 - 150,000 per year.") == SalaryExtraction(
            120000, 150000, None, "yearly"
        )


class TestHourlyAndOtherPeriods:
    def test_slash_hr(self):
        assert _sal("$60/hr") == SalaryExtraction(60, None, "USD", "hourly")

    def test_per_hour_range(self):
        assert _sal("$45 - $60 per hour") == SalaryExtraction(
            45, 60, "USD", "hourly"
        )

    def test_hourly_word(self):
        assert _sal("hourly rate of $25.50") == SalaryExtraction(
            25.5, None, "USD", "hourly"
        )

    def test_period_before_amount(self):
        assert _sal("annual salary of $95,000") == SalaryExtraction(
            95000, None, "USD", "yearly"
        )

    def test_hourly_fallback_for_small_anchored_range(self):
        assert _sal("Pay range: $25 - $35") == SalaryExtraction(
            25, 35, "USD", "hourly"
        )

    def test_monthly(self):
        assert _sal("$8,000 - $10,000 per month") == SalaryExtraction(
            8000, 10000, "USD", "monthly"
        )

    def test_weekly(self):
        assert _sal("salary $2,000 - $2,500 per week") == SalaryExtraction(
            2000, 2500, "USD", "weekly"
        )

    def test_daily(self):
        assert _sal("$400/day") == SalaryExtraction(400, None, "USD", "daily")

    def test_up_to_single(self):
        assert _sal("earn up to $75/hour") == SalaryExtraction(
            None, 75, "USD", "hourly"
        )


class TestCurrencies:
    def test_pounds(self):
        assert _sal("£50,000 - £70,000 per annum") == SalaryExtraction(
            50000, 70000, "GBP", "yearly"
        )

    def test_euros(self):
        assert _sal("salary €60,000 - €80,000") == SalaryExtraction(
            60000, 80000, "EUR", "yearly"
        )

    def test_mixed_currencies_rejected(self):
        assert _sal("$100,000 - €120,000") is None

    def test_non_usd_annualized_wiring_ignores(self):
        assert extract_annualized_usd("salary £90,000 - £100,000") == (None, None)


class TestHtmlAndMarkdown:
    def test_html_tags_stripped(self):
        assert _sal(
            "<li>Compensation: <b>$100,000</b> - $140,000</li>"
        ) == SalaryExtraction(100000, 140000, "USD", "yearly")

    def test_entities_unescaped(self):
        assert _sal("Pay &amp; Benefits: $98,000 - $120,000") == SalaryExtraction(
            98000, 120000, "USD", "yearly"
        )

    def test_markdown(self):
        assert _sal("**Salary:** $130k - $160k\n- Remote\n- US") == SalaryExtraction(
            130000, 160000, "USD", "yearly"
        )

    def test_plain_text_to_plain_text(self):
        assert to_plain_text("  a \n b ") == "a b"


class TestNegativeCases:
    def test_401k_match(self):
        assert _sal("We offer a 401k match and great benefits.") is None

    def test_401k_parens(self):
        assert _sal("401(k) matching after 6 months.") is None

    def test_years_of_experience(self):
        assert _sal("Requires 5-7 years of experience.") is None

    def test_revenue(self):
        assert _sal("We are a $2B in revenue company.") is None

    def test_funding_round(self):
        assert _sal("Raised $50M Series B last year.") is None

    def test_million_funding(self):
        assert _sal("$100 million funding round closed.") is None

    def test_employee_count(self):
        assert _sal("Team of 10,000 employees across offices.") is None

    def test_gift_card(self):
        assert _sal("Get a $500 gift card on signing.") is None

    def test_stipend(self):
        assert _sal("Includes a $2,000 per month stipend for parking.") is None

    def test_gift_card_with_salary_context(self):
        assert _sal("Salary comes with a $500 gift card.") is None

    def test_relocation_with_salary_context(self):
        assert _sal("Competitive salary. Relocation package up to $20,000.") is None

    def test_signing_bonus_only(self):
        assert _sal("signing bonus of $10,000 and great perks.") is None

    def test_phone_number(self):
        assert _sal("Call 555-867-5309 for details.") is None

    def test_zip_code(self):
        assert _sal("Office located in Austin, TX 78701.") is None

    def test_unanchored_bare_range(self):
        assert _sal("We shipped 25 - 35 features.") is None

    def test_unanchored_hourly_range(self):
        assert _sal("Budget between $25 - $35 for lunch.") is None

    def test_bonus_after_salary_range_is_kept(self):
        # "plus bonus" after a real range must not poison the range.
        assert _sal("$120,000 - $150,000 plus bonus").min_amount == 120000


class TestSanityBounds:
    def test_yearly_too_high(self):
        assert _sal("salary of $2,000,000") is None

    def test_yearly_too_low(self):
        assert _sal("salary range $10,000 - $15,000") is None

    def test_hourly_too_low(self):
        assert _sal("$3/hr") is None

    def test_hourly_too_high(self):
        assert _sal("$900/hr") is None

    def test_inverted_range(self):
        assert _sal("salary $150,000 - $120,000") is None

    def test_pto_days_not_salary(self):
        assert _sal("PTO: 15 - 20 days per year") is None

    def test_empty_and_none(self):
        assert _sal(None) is None
        assert _sal("") is None
        assert _sal("No numbers here.") is None


class TestAnnualize:
    def test_yearly_passthrough(self):
        assert annualize(100000, 120000, "yearly") == (100000, 120000)

    def test_hourly(self):
        assert annualize(60, None, "hourly") == (124800, None)

    def test_monthly(self):
        assert annualize(10000, 12000, "monthly") == (120000, 144000)

    def test_weekly_and_daily(self):
        assert annualize(2000, None, "weekly") == (104000, None)
        assert annualize(500, None, "daily") == (130000, None)


class TestAnnualizedUsd:
    def test_yearly_range(self):
        assert extract_annualized_usd("$120k-$150k") == (120000, 150000)

    def test_hourly_annualized(self):
        assert extract_annualized_usd("pay range: $50 - $60 per hour") == (
            104000,
            124800,
        )

    def test_monthly_annualized(self):
        assert extract_annualized_usd("salary is $10,000 monthly") == (120000, None)

    def test_no_salary(self):
        assert extract_annualized_usd("Join our team of 10,000 employees.") == (
            None,
            None,
        )


class TestFalsePositiveRegressions:
    def test_hyphenated_to_range(self):
        assert _sal("We offer a pay range of $8-to- $65 per hour.") == SalaryExtraction(
            8, 65, "USD", "hourly"
        )

    def test_glued_and_and_trailing_asterisk(self):
        assert _sal("salary between $140,400and $232,200/year") == SalaryExtraction(
            140400, 232200, "USD", "yearly"
        )
        assert _sal("Salary: $195,000 to $280,000*") == SalaryExtraction(
            195000, 280000, "USD", "yearly"
        )

    def test_space_grouped_foreign_amount_rejected(self):
        assert extract_annualized_usd("Base Salary Range 310 000 zł — 372 000 zł PLN") == (
            None,
            None,
        )

    def test_ratio_not_hourly_pay(self):
        assert _sal("Pay is great. We offer 24/5 trading") is None

    def test_401k_and_experience_and_funding(self):
        assert _sal("401k match, 5-7 years of experience, raised $100,000,000") is None
        assert _sal("Our 401(k) plan; pay is competitive; 10 to 15 years") is None
