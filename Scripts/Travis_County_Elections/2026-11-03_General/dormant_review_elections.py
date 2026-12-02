#-----------------------------------------------------------------------------
# dormant_review_elections.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# The Travis County registrar's vote-history column codes, newest first, with
# election dates and readable labels.  Used by the dormant voter review to turn
# the history columns of the Registered_Voters_With_History lists into a
# chronology.
#-----------------------------------------------------------------------------
"""dormant_review_elections.py""" # for pylint
# pylint: disable=line-too-long,multiple-statements
import datetime as dt

# Elections from the March 2016 primary onward, with their dates.  G26 and GR25
# are not history columns in the county files; they come from the rosters.
DATED = [
    ('G26',  '2026-11-03', 'November 2026 general'),
    ('PR26', '2026-05-26', 'May 2026 primary runoff'),
    ('L26',  '2026-05-02', 'May 2026 local'),
    ('P26',  '2026-03-03', 'March 2026 primaries'),
    ('GR25', '2025-12-09', 'December 2025 runoff'),
    ('G25',  '2025-11-04', 'November 2025 election'),
    ('L25',  '2025-05-03', 'May 2025 local'),
    ('GR24', '2024-12-10', 'December 2024 runoff'),
    ('G24',  '2024-11-05', 'November 2024 general'),
    ('LR24', '2024-06-15', 'June 2024 local runoff'),
    ('PR24', '2024-05-28', 'May 2024 primary runoff'),
    ('L24',  '2024-05-04', 'May 2024 local'),
    ('P24',  '2024-03-05', 'March 2024 primaries'),
    ('G23',  '2023-11-07', 'November 2023 election'),
    ('L23',  '2023-05-06', 'May 2023 local'),
    ('GR22', '2022-12-13', 'December 2022 runoff'),
    ('G22',  '2022-11-08', 'November 2022 general'),
    ('LR22', '2022-06-18', 'June 2022 local runoff'),
    ('PR22', '2022-05-24', 'May 2022 primary runoff'),
    ('L22',  '2022-05-07', 'May 2022 local'),
    ('P22',  '2022-03-01', 'March 2022 primaries'),
    ('SE22', '2022-01-25', 'January 2022 special'),
    ('G21',  '2021-11-02', 'November 2021 election'),
    ('L21',  '2021-05-01', 'May 2021 local'),
    ('GR20', '2020-12-15', 'December 2020 runoff'),
    ('CB20', '2020-11-03', 'November 2020 (second record)'),
    ('G20',  '2020-11-03', 'November 2020 general'),
    ('SE20', '2020-07-14', 'July 2020 special'),
    ('PR20', '2020-07-14', 'July 2020 primary runoff'),
    ('P20',  '2020-03-03', 'March 2020 primaries'),
    ('G19',  '2019-11-05', 'November 2019 election'),
    ('GA19', '2019-05-04', 'May 2019 local'),
    ('GR18', '2018-12-11', 'December 2018 runoff'),
    ('G18',  '2018-11-06', 'November 2018 general'),
    ('PR18', '2018-05-22', 'May 2018 primary runoff'),
    ('GA18', '2018-05-05', 'May 2018 local'),
    ('P18',  '2018-03-06', 'March 2018 primaries'),
    ('G17',  '2017-11-07', 'November 2017 election'),
    ('GA17', '2017-05-06', 'May 2017 local'),
    ('GR16', '2016-12-13', 'December 2016 runoff'),
    ('G16',  '2016-11-08', 'November 2016 general'),
    ('SE16', '2016-08-13', 'August 2016 special'),
    ('PR16', '2016-05-24', 'May 2016 primary runoff'),
    ('GA16', '2016-05-07', 'May 2016 local'),
    ('P16',  '2016-03-01', 'March 2016 primaries'),
]

# The 2025 history file's columns, newest first, from P16 back to 1990.  Older
# columns carry no date here; the file's own order gives their sequence.
OLDER = [
    'SE15', 'G15', 'GA15', 'GR14', 'G14', 'PR14', 'GA14', 'P14', 'GR13', 'G13',
    'GA13', 'G12', 'PR12', 'P12', 'GA12', 'SE12', 'G11', 'GR11', 'GA11', 'G10',
    'GR10', 'GA10', 'PR10', 'P10', 'G09', 'GA09', 'G08', 'GR08', 'GA08', 'PR08',
    'P08', 'G07', 'GA07', 'G06', 'GA06', 'PR06', 'P06', 'GLR6', 'GL06', 'G05',
    'GR05', 'GA05', 'G04', 'GA04', 'PR04', 'P04', 'G03', 'GR03', 'GA03', 'SE03',
    'G02', 'PR02', 'P02', 'G01', 'G00', 'PR00', 'P00', 'G99', 'G98', 'GA98',
    'PR98', 'P98', 'GC97', 'GA97', 'G96', 'SE96', 'PR96', 'P96', 'G94', 'P94',
    'G92', 'P92', 'G90', 'P90',
]

ORDER = [c for c, _, _ in DATED] + OLDER            # newest first
ORDER_IX = {c: i for i, c in enumerate(ORDER)}
EDATE = {c: dt.date.fromisoformat(d) for c, d, _ in DATED}
EDESC = {c: t for c, _, t in DATED}

_KIND = [('GLR', 'June local runoff'), ('GR', 'December runoff'),
         ('LR', 'June local runoff'), ('PR', 'May primary runoff'),
         ('GA', 'May local'), ('GC', 'city election'), ('GL', 'May local'),
         ('SE', 'special'), ('CB', 'November'), ('L', 'May local'),
         ('P', 'March primaries'), ('G', 'November')]


def label(code):
    """Readable label for any history code, dated or not."""
    if code in EDESC:
        return EDESC[code]
    digits = ''.join(ch for ch in code if ch.isdigit())
    kind = ''
    for pre, text in _KIND:
        if code.startswith(pre):
            kind = text
            break
    if len(digits) == 2:
        y = int(digits)
        year = 1900 + y if y >= 90 else 2000 + y
    elif len(digits) == 1:          # GLR6 = 2006 local runoff
        year = 2006
    else:
        year = None
    return '%s %s' % (year, kind) if year else code


def year_of(code):
    if code in EDATE:
        return EDATE[code].year
    digits = ''.join(ch for ch in code if ch.isdigit())
    if len(digits) == 2:
        y = int(digits)
        return 1900 + y if y >= 90 else 2000 + y
    if len(digits) == 1:
        return 2006
    return None
