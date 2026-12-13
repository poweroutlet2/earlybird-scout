PAIR_QUESTIONS = {
    "requirements": {
        "type": "noul",
        "instructions": "Does the candidate plausibly meet the minimum required relevant experience, education and core technical skills for this specific job? A gap of at most one required year is plausible if skills align. Missing optional/preferred skills is acceptable; missing mandatory degree, many years or specialized domain experience is not.",
    },
    "field": {
        "type": "noul",
        "instructions": "Are the primary duties of this job in the professional field and type of work the candidate seeks, as described by their resume and search?",
    },
    "eligibility": {
        "type": "noul",
        "instructions": "Is this candidate eligible and interested given required clearance, citizenship, visa sponsorship and remote work constraints? Candidate wants US remote only. Explicit hybrid/on-site or excluded location means no. Sponsorship not mentioned is uncertain, not automatically no. Required clearance means no for these candidates.",
    },
}
ROLE_QUESTION = {
    "type": "noul",
    "instructions": "Would someone searching for the candidate's job_title (or any of its related_titles) at the candidate's levels treat this posting as the same kind of role? Compare only the posting's title, seniority and primary duties with the search. Specialization, technology stack, industry and company do not matter. People-management roles (manager of people, director, head of, VP) do not match an individual-contributor search unless the search asks for them.",
}
