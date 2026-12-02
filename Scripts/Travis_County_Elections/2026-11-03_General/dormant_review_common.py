#-----------------------------------------------------------------------------
# dormant_review_common.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Shared paths and helpers for the Travis County G26 dormant voter review.
#-----------------------------------------------------------------------------
"""dormant_review_common.py""" # for pylint
# pylint: disable=line-too-long

import datetime as dt
import os
import tempfile


# Repository root, three directories above this script
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                    os.pardir, os.pardir, os.pardir))

# Input data directories
VOTER_ROSTERS = os.path.join(REPO, "Voter_Rosters", "TX_Travis_County")
VOTER_LISTS = os.path.join(REPO, "Voter_Lists", "TX_Travis_County")

# Where the review and its companion records file are written
OUTPUT_DIR = os.path.join(REPO, "State_Election_Info", "Texas_Election_Info")
STEM = "Travis_County_G26_Dormant_Voter_Review_2026-12-02"

# Scratch directory for the intermediate files the stages pass to each other.
# Override with the DORMANT_REVIEW_WORK environment variable.
WORK = os.environ.get("DORMANT_REVIEW_WORK") or os.path.join(
    tempfile.gettempdir(), "travis_g26_dormant_review")

# Election Day, and the two dates the two questions are asked about
ELECTION_DAY = dt.date(2026, 11, 3)
WINDOW_START = dt.date(2016, 11, 3)     # ten years before Election Day
P24_DATE = dt.date(2024, 3, 5)          # the March 2024 primary

# A registration dated earlier than the voter's 17th birthday cannot be a
# registration date: Texas allows registering at 17 years and 10 months.
MIN_AGE_DAYS = 17 * 365


#-----------------------------------------------------------------------------
# work_path()
#-----------------------------------------------------------------------------
def work_path(name):
    """Return the path to an intermediate file, creating the directory"""

    os.makedirs(WORK, exist_ok=True)
    return os.path.join(WORK, name)


#-----------------------------------------------------------------------------
# parse_date()
#-----------------------------------------------------------------------------
def parse_date(text):
    """Parse a date in any of the formats the county's files use"""

    text = (text or "").strip()

    if not text:
        return None

    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y"):
        try:
            return dt.datetime.strptime(text, fmt).date()
        except ValueError:
            pass

    return None


#-----------------------------------------------------------------------------
# years_between()
#-----------------------------------------------------------------------------
def years_between(start, end=ELECTION_DAY):
    """Return the number of years between two dates, as a float"""

    return (end - start).days / 365.2425
