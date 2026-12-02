# Travis County November 2026 General Election: Voters Who Were Registered but Had Not Been Voting

**Election:** November 3, 2026 General Election (G26)\
**County:** Travis County, Texas\
**Question:** which Travis County voters were registered in time for the earlier elections, did not vote in them, and voted in G26 — and in particular, which had not voted in Travis in the previous ten years\
**Data:**

- **Who voted in G26:** Travis County's G26 roster ZIP of November 9, 2026 (`G26-Voter-Rosters_2026-11-09.zip`).
- **Who voted earlier:** two independent families of records, used together (section 2).
  - **Published rosters** for the eleven Travis elections from November 2023 to May 2026, and the Secretary of State (SOS) roster files for the March 2024 primaries.
  - **The registrar's vote history** in the Travis County `Registered_Voters_With_History` lists of October 24, 2024, October 25, 2025 and July 6, 2026. The 2025 list carries 113 elections back to the March 1990 primary.
- **When each voter registered:** the county's `Registered_Voter_List` of October 20, 2026 (the list the participation review used) and of November 16, 2026, and the effective registration dates in the history lists.
- **Status, age:** the November 2, 2026 Official List of Registered Voters (`2026-11-02_G26_Travis_OLRV_Final.csv`) and the November 16, 2026 Voter List.

**Date:** December 2, 2026.

**Relation to the earlier review.** This review extends the *Travis County November 2026 General Election: Voter Participation and Data Review* of November 5, 2026 (rebuilt November 13). That review found **93,194 G26 voters (17.0%) who did not vote in P24, G24 or P26**, and its section 5.1 found that **27,911** of them had an effective registration date on or before the March 5, 2024 primary, so they could have voted in all three. This review reproduces both figures exactly (section 6) and then answers two further questions: whether those voters voted in any *other* Travis election in the meantime, and how far back their non-voting runs.

This review uses public rosters (Texas Election Code §87.121) and county voter registration lists. Records are identified only by VUID (state voter ID). No voter names, home addresses or dates of birth are reproduced. Ages and address counts appear only as counts; registrations are described by precinct and ZIP code, not by street address. The records behind every group below are listed by VUID in the companion file **Travis_County_G26_Dormant_Voter_Review_2026-12-02_Records.csv**.

The companion file has one row per record, with the columns `section`, `category` and `vuid`, then the voter's effective registration date, the years they had been registered at G26, their last recorded Travis vote and its description, the number of Travis elections held since their registration took effect, the `ten_year_dormant` and `never_voted_on_record` flags, which registrar history lists and which registration lists they appear on, their status on the November 16 list, precinct, ZIP code, G26 voting method and roster date. Its records are in sections D1 through D4:

| Section | Records | What it lists | Report section |
|------|------:|------------------------------------------------------|--------|
| D1 | 24,972 | Registered in Travis before the March 2024 primary, voted in G26, and no recorded Travis vote in any of the twelve elections from that primary onward. The `ten_year_dormant` column marks the 1,470 of section 5. | 3, 5 |
| D2 | 40 | Ten-year candidates on none of the registrar history lists, so their 2016-2022 voting could not be checked (also in D1) | 5, 7 |
| D3 | 15 | Effective registration date earlier than the voter's 17th birthday, so the date is not credible; excluded from every count in this report | 7 |
| D4 | 3 | VUID in the 33xxxxxxxx range (first registered in Texas recently) with an effective registration date on or before November 3, 2016 (also in D1) | 7 |
| **Total** | **25,030** | | |

D2 and D4 cross-reference voters who are also listed in D1, so the file holds 24,987 distinct VUIDs: the 24,972 of D1 and the 15 of D3.

## 1. Summary

**The main list.** Of the 548,831 G26 voters with a VUID on the county's November 9 roster, **24,972 were registered in Travis before the March 2024 primary and have no recorded Travis vote in any of the twelve elections held from that primary through the May 2026 primary runoff.** For these voters, G26 is the only Travis election they are recorded as voting in since at least March 2024. They are section D1 of the companion file.

- They are 4.6% of all G26 voters, and 26.8% of the 93,194 who did not vote in P24, G24 or P26.
- **42.5% (10,613) have no recorded Travis vote in any election back to 1990.**
- Of those who had voted before, most had voted fairly recently: 26.7% of the group last voted in 2020 and 19.4% in 2022. Only 3.8% of the group last voted before 2017.
- Starting from the earlier review's 27,911 voters registered by the March 2024 primary who skipped P24, G24 and P26, **2,947 did vote in another Travis election in that period** — most often the November 2025 election (1,417) or the May 2026 primary runoff (522) — and 15 more were removed because their registration date is not credible (section 7).

**The ten-year group.** **1,470 G26 voters were registered in Travis on or before November 3, 2016 and have no recorded vote in any of the 40 Travis elections held in the ten years before G26.**

- **1,013 of them (68.9%) have no recorded Travis vote in any election back to the March 1990 primary.** They had been registered a long time: 49 since before 1996, 152 from 1996 to 2005, 170 from 2006 to 2011, 411 from 2012 to 2015 and 231 in 2016.
- The other 457 last voted before November 2016: 41 earlier in 2016, 210 in 2012-2015, 133 in 2008-2011, 58 in 2000-2007 and 15 before 2000.
- **1,226 of the 1,470 are blank for those ten years on all three registrar history lists**, which were exported in 2024, 2025 and 2026, so three separate exports agree.
- They are only 0.27% of G26 voters. The group is small, and nothing about it looks organized: **the most any single residence address contributes is 3 voters**, against 39 for the wider 24,972, and against the 1,047 of its group that the earlier review found at a single University of Texas address.
- **How they voted:** 39.0% voted on Election Day, against 18.6% of all G26 voters — long-dormant voters turned out late, like the new registrants in the earlier review.
- **Age:** they are not mainly young. 37.1% are 28-39, 19.6% are 40-49, 25.4% are 50-64 and 17.9% are 65 or older. Nobody in the group is under 28, which is what a registration ten or more years old implies.
- **Status:** 94.4% were active on the November 16 Voter List and 5.5% in suspense.
- **No overlap with the deceased-voter list:** none of the 1,470, and none of the 24,972, is on the Elly (theelectorlist.com) deceased-voter list of May 1, 2026.

**How dormancy falls off.** The longer the span, the fewer voters:

| Registered at least | Travis elections in the span | Registered that long and no recorded vote in the span | Checkable on a history list | No recorded vote ever |
|---|---:|---:|---:|---:|
| 2 years (since Nov 3, 2024) | 8 | 28,615 | 28,363 | 13,457 |
| 5 years (since Nov 3, 2021) | 21 | 13,711 | 13,591 | 4,668 |
| 8 years (since Nov 3, 2018) | 33 | 2,675 | 2,611 | 1,685 |
| **10 years (since Nov 3, 2016)** | **40** | **1,510** | **1,470** | **1,013** |
| 12 years (since Nov 3, 2014) | 52 | 1,003 | 981 | 623 |
| 15 years (since Nov 3, 2011) | 63 | 587 | 572 | 366 |
| 20 years (since Nov 3, 2006) | 83 | 298 | 286 | 219 |
| 25 years (since Nov 3, 2001) | 98 | 146 | 139 | 117 |

**What this does and does not show.** A long-registered voter with no vote on record who turns out in a general election is ordinary behaviour: 17% of the G26 electorate had not voted in P24, G24 or P26 at all. The ten-year group is 0.27% of G26 voters, it is spread across the county, and it is concentrated at no address. The records are worth checking because non-voting that long leaves a registration exposed to being used by someone else, and because the registrar's history is the only evidence for 2016-2022 (section 8) — not because the pattern is itself evidence of anything wrong.

## 2. Data and method

**Who counts as having voted in G26.** A voter on Travis County's November 9 G26 roster with a 10-digit VUID: 548,831 voters. Where the ZIP has a corrected file (`_UPDATED`, `_UPDATED_2`), the correction replaces the original; the blank template adds no voters; the 3,482 limited-ballot voters are listed by name only and have no VUID. This reproduces the earlier review's 552,364 roster records and 548,831 distinct voters exactly (section 6).

**Who counts as having voted earlier.** A voter counts as having voted in an earlier election when **either** record family says so:

- **Published rosters.** The county's roster ZIPs for G23, P24, L24, G24, GR24, L25, G25, GR25, P26, L26 and PR26, parsed the same way as the G26 roster (for the primaries, the Democratic and Republican worksheets are read separately), plus the SOS per-day roster files for the March 2024 primaries, because the county's P24 Election Day roster is short by about 2,455 voters.
- **The registrar's vote history.** The `*VOTED` columns of the county's `Registered_Voters_With_History` lists. Three lists are used, so an election that one export records and another does not is still counted:

  | List | Downloaded | Elections covered | G26 voters on it |
  |---|---|---|---:|
  | `2026-07-06_Registered_Voters_With_History.csv` | July 6, 2026 | 42, March 2016 primary to May 2026 runoff | 515,488 |
  | `2025-10-25 Registered_Voters_With_History.csv` | October 25, 2025 | 113, March 1990 primary to May 2025 | 484,689 |
  | `2024-10-24 Registered_Voters_With_History.csv` | October 24, 2024 | 111, March 1990 primary to the G24 columns (blank, as the list predates G24) | 468,825 |

  The county's lists of January 17 and February 10, 2026 are byte-for-byte copies of the October 25, 2025 list and add nothing.

Taking the two families together matters in both directions. The rosters hold about 0.37% of each election's voters that the history columns do not, and every December 2025 runoff voter, because the lists have no `GR25` column. The history holds voters the rosters do not, among them the November 2023 Election Day voters, because that roster ZIP has no Election Day file. Section 6 quantifies both.

**When each voter registered.** The effective date of registration (EDR) from the October 20, 2026 Voter List, falling back, in order, to that list's registration date where the EDR is blank, then to the November 16, 2026 Voter List. This is the earlier review's rule plus one extension: 23 voters absent from the October 20 list but present on the November 16 list are given their November 16 date rather than being left out.

**A date must be credible.** An EDR earlier than the voter's 17th birthday (comparing it with the date of birth on the November 2 OLRV) cannot be a registration date; Texas allows registering at 17 years and 10 months. 15 such records were found, 12 of them in the ten-year candidates, and several of these EDRs are the voter's own birth date. They are excluded from every count above and listed in section D3.

**The ten-year window.** November 3, 2016 to November 2, 2026, the ten years ending the day before Election Day. 40 Travis elections fall in it, from the November 8, 2016 general to the May 26, 2026 primary runoff. The March, May and August 2016 elections fall outside it and are not counted as votes "in the ten years", though they are reported as a voter's last recorded vote.

**Limitations are in section 8.**

## 3. Registered before the March 2024 primary, and voted only in G26

The earlier review's section 5.1 identified 27,911 voters who skipped P24, G24 and P26 although their registration was effective by the March 5, 2024 primary. Twelve Travis elections were held from that primary through the May 2026 primary runoff. Testing all twelve, rather than three, removes the voters who did turn out somewhere in that period:

| | Voters |
|---|---:|
| G26 voters with no P24, G24 or P26 vote (earlier review, section 5) | 93,194 |
| Of these, registration effective by March 5, 2024, on the October 20 Voter List (earlier review, section 5.1) | 27,911 |
| Adding 23 voters absent from the October 20 list but registered by then on the November 16 list | 27,934 |
| Less voters who did vote in another Travis election from March 2024 onward | −2,947 |
| Less voters whose registration date is not credible (section 7) | −15 |
| **Registered before the March 2024 primary and voted in no Travis election from it until G26** | **24,972** |

The 2,947 removed voted in one or more of:

| Election | Voters |
|---|---:|
| March 2024 primaries | 22 |
| May 2024 local | 124 |
| May 2024 primary runoff | 18 |
| June 2024 local runoff | 8 |
| November 2024 general | 778 |
| December 2024 runoff | 35 |
| May 2025 local | 62 |
| November 2025 election | 1,417 |
| December 2025 runoff | 33 |
| March 2026 primaries | 332 |
| May 2026 local | 76 |
| May 2026 primary runoff | 522 |

The November 2024 general figure deserves a note: 778 of these voters are recorded in the registrar's history as voting in G24 although they are on neither the county's G24 roster nor the state's G24 files. The earlier review found the same disagreement at a larger scale (its section 10: 4,514 G24 history entries with no roster record, and 1,359 G24 roster records with no history entry). Counting these 778 as having voted is the conservative choice here.

**Their last recorded Travis vote:**

| Last recorded vote | Voters | Share |
|---|---:|---:|
| None on record back to 1990 | 10,613 | 42.5% |
| 2023 | 462 | 1.9% |
| 2022 | 4,852 | 19.4% |
| 2021 | 595 | 2.4% |
| 2020 | 6,665 | 26.7% |
| 2017-2019 | 834 | 3.3% |
| 2012-2016 | 735 | 2.9% |
| 2002-2011 | 190 | 0.8% |
| Before 2002 | 26 | 0.1% |

**How long they had been registered**, measured from the effective date to Election Day 2026:

| Years registered | Voters | Share |
|---|---:|---:|
| 2.7 to 5 | 6,860 | 27.5% |
| 5 to 10 | 9,843 | 39.4% |
| 10 to 15 | 3,796 | 15.2% |
| 15 to 20 | 1,532 | 6.1% |
| 20 or more | 2,941 | 11.8% |

The median voter in this group had been registered **7.2 years**, and **30 Travis elections** had been held between their registration taking effect and G26.

**Compared with all G26 voters:**

| | Registered before P24, only G26 | All G26 voters |
|---|---:|---:|
| Voted on Election Day | 37.4% | 18.6% |
| Voted early in person | 59.3% | 77.9% |
| Voted by mail | 3.3% | 3.6% |
| Under 28 on Election Day | 24.2% | 15.4% |
| 65 or older | 10.0% | 19.7% |
| Active on the November 16 list | 91.8% | 97.0% |
| In suspense | 8.1% | 2.8% |

Note that 24.2% are under 28 even though all of them registered by March 2024. By construction they were 20 to 27 on Election Day, so they registered in their late teens or early twenties and skipped the first elections they were eligible for.

**Where they live.** Largely the same ZIP codes the earlier review found for the whole 93,194 group, but without the University of Texas ZIP 78705, and with 78753 and 78724 in its place:

| ZIP | Registered before P24, only G26 | All G26 voters | Share |
|---|---:|---:|---:|
| 78660 | 2,653 | 43,502 | 6.1% |
| 78744 | 1,313 | 16,003 | 8.2% |
| 78745 | 1,240 | 26,503 | 4.7% |
| 78653 | 1,134 | 14,226 | 8.0% |
| 78748 | 1,100 | 24,554 | 4.5% |
| 78753 | 955 | 12,105 | 7.9% |
| 78704 | 842 | 22,630 | 3.7% |
| 78741 | 799 | 11,332 | 7.1% |
| 78724 | 715 | 7,957 | 9.0% |
| 78758 | 712 | 13,686 | 5.2% |

**Address concentration.** The 24,972 are at 20,199 distinct residence addresses. The largest holds 39 of them and the ten largest hold 232 between them. There is no address at which this group is massed.

## 4. How far back the dormancy runs

The table in section 1 gives, for each span, the voters whose registration was effective at least that long before Election Day and who have no recorded Travis vote anywhere in that span. Two things stand out.

- **The drop from 5 to 8 years is the steep one:** 13,711 voters had been registered 5 years without voting, and only 2,675 had been registered 8 years without voting. The difference of 11,036 splits almost evenly in two. 5,486 of them registered after November 3, 2018, so the 8-year test cannot apply to them. The other 5,550 did vote in one of the twelve elections that the 8-year span adds and the 5-year span does not cover — and 5,479 of those 5,550 voted in the November 2020 or the November 2018 general election.
- **"No recorded vote ever" is the usual case once the span passes five years:** 34% of the 5-year group have no vote on record back to 1990, then the share runs between 64% and 69% for the 8-, 10-, 12- and 15-year groups, and reaches 77% at 20 years and 84% at 25. The 2-year group's 47% is high for a different reason: it includes voters who registered in 2023 or 2024 and had few earlier elections to vote in.

## 5. The ten-year group

**1,470 G26 voters were registered in Travis on or before November 3, 2016 and have no recorded vote in any of the 40 Travis elections held in the ten years before G26.** A further 40 voters meet the registration test but are on none of the registrar history lists, so their 2016-2022 voting cannot be checked; they are section D2 and are not counted here.

**Confidence in the ten-year finding:**

| | Voters |
|---|---:|
| Registration effective on or before November 3, 2016 and no recorded vote in the window | 1,522 |
| Less registration dates that are not credible (section 7) | −12 |
| Registered ten years, no recorded vote in the window | 1,510 |
| Of these, on at least one registrar history list (2016-2022 checkable) | 1,470 |
| On two of the three lists | 1,239 |
| On all three lists (2024, 2025 and 2026 exports all blank for the window) | 1,226 |
| On none of the lists (section D2) | 40 |

**Their last recorded Travis vote:**

| Last recorded vote | Voters |
|---|---:|
| None on record back to the March 1990 primary | 1,013 |
| Earlier in 2016 (March, May or August) | 41 |
| 2012-2015 | 210 |
| 2008-2011 | 133 |
| 2000-2007 | 58 |
| Before 2000 | 15 |

**When they registered:**

| Effective registration date | Voters |
|---|---:|
| 2016 (on or before November 3) | 237 |
| 2012-2015 | 485 |
| 2006-2011 | 301 |
| 1996-2005 | 314 |
| Before 1996 | 133 |

The median voter in the ten-year group had been registered **15.1 years** at G26, the longest 50.7 years, and the median voter had had **60 Travis elections** to vote in since their registration took effect.

**Age on Election Day.** The group has nobody under 28, is weighted towards the thirties, and has slightly fewer voters over 65 than the electorate as a whole. It is not the young, new-registrant profile the earlier review found for the 93,194:

| Age | Ten-year group | All G26 voters |
|---|---:|---:|
| Under 28 | 0 | 15.4% |
| 28-39 | 37.1% | 24.1% |
| 40-49 | 19.6% | 18.3% |
| 50-64 | 25.4% | 22.3% |
| 65-79 | 15.0% | 16.0% |
| 80 or older | 2.9% | 3.7% |

Nobody in the group is under 28, which is what a registration from 2016 or earlier implies, and is a sign that the registration dates in the group are internally consistent once the 12 records of section 7 are set aside.

**How they voted:**

| Method | Ten-year group | All G26 voters |
|---|---:|---:|
| Election Day | 39.0% | 18.6% |
| Early in person | 56.6% | 77.9% |
| Mail | 4.4% | 3.6% |

**Status on the November 16, 2026 Voter List:** 1,387 active (94.4%), 81 in suspense (5.5%), 2 not on the list.

**Where they live.** Spread across the county, in the eastern and northern ZIP codes. Among ZIP codes with at least 1,000 G26 voters the highest share is 0.88%, in 78617; the only higher shares are in three ZIP codes with very few G26 voters (78640, 1 of 23; 78612, 3 of 95; 78719, 5 of 383):

| ZIP | Ten-year group | All G26 voters | Share |
|---|---:|---:|---:|
| 78660 | 190 | 43,502 | 0.44% |
| 78744 | 105 | 16,003 | 0.66% |
| 78745 | 82 | 26,503 | 0.31% |
| 78748 | 74 | 24,554 | 0.30% |
| 78753 | 68 | 12,105 | 0.56% |
| 78653 | 61 | 14,226 | 0.43% |
| 78617 | 48 | 5,470 | 0.88% |
| 78724 | 48 | 7,957 | 0.60% |
| 78723 | 45 | 16,931 | 0.27% |
| 78704 | 45 | 22,630 | 0.20% |
| 78741 | 44 | 11,332 | 0.39% |
| 78749 | 40 | 17,760 | 0.23% |

**Address concentration.** The 1,470 are at 1,416 distinct residence addresses. The largest holds **3** of them, the five largest hold 13 between them and the ten largest hold 23. For the 1,013 with no vote on record the largest address also holds 3, at 981 distinct addresses. There is no clustering to follow up.

**Are they really long-registered in Travis?** The registration date is the county's own, but presence on an old list is stronger evidence:

| | Voters |
|---|---:|
| On the Travis list of October 24, 2024 | 1,233 |
| First appear on the list of October 25, 2025 | 10 |
| First appear on the list of July 6, 2026 | 227 |
| On the October 20, 2026 Voter List | 1,469 |
| On the November 16, 2026 Voter List | 1,468 |
| Same effective registration date on every source that has one | 1,401 |

The 227 who appear only from July 2026 have an effective date of 2016 or earlier but no Travis list record before mid-2026. Either the registration was re-created in TEAM with the original effective date preserved, or the voter moved away and back. Their ten-year dormancy in Travis still holds on the records available; what is uncertain is whether they were continuously on the Travis rolls, and whether they voted somewhere else in Texas (section 8).

## 6. Checks

**The G26 roster parse reproduces the earlier review exactly.**

| | This review | Earlier review |
|---|---:|---:|
| G26 roster records (after corrections replace originals) | 552,364 | 552,364 |
| Distinct G26 voters with a VUID | 548,831 | 548,831 |
| Limited-ballot voters, by name only | 3,482 | 3,482 |
| Repeated roster rows | 49 | 49 |
| Nine-digit IDs excluded | 2 | 2 |

**The earlier election rosters reproduce it too.**

| Election | County roster, this review | County roster, earlier review | SOS files, this review | SOS files, earlier review |
|---|---:|---:|---:|---:|
| P24 | 149,886 + 4,808 SOS-only = 154,694 voters | 152,217 + 2,476 SOS-only = 154,693 voters | 152,932 | 152,931 |
| G24 | 583,188 | 583,188 | 579,125 | 579,124 |
| P26 | 273,739 | 273,739 | 272,188 | 272,188 |
| G26 | 548,831 | 548,831 | 544,777 | 544,473 |

- **P24:** the two reviews split the same voters differently between "county" and "state only" — the earlier review folded the SOS Election Day supplement into its county column — but the union, which is what "voted in P24" means, agrees to within one voter.
- **G26 SOS files:** 304 more voters here than in the earlier review, which re-downloaded the state's files on November 12. The G26 SOS files are not used for any figure in this report.

**The participation review's section 5 figures reproduce exactly.**

| | This review | Earlier review |
|---|---:|---:|
| G26 voters with no P24, G24 or P26 vote | 93,194 | 93,194 |
| Returning voters (voted in at least one) | 455,637 | 455,637 |
| Registration effective after P26 | 34,929 | 34,929 |
| Between G24 and P26 | 20,957 | 20,957 |
| Between P24 and G24 | 3,985 | 3,985 |
| By the P24 primary | 27,911 | 27,911 |
| Not on the October 20 Voter List | 5,412 | 5,412 |

**The registrar's history against the published rosters**, counting G26 voters only. "Roster only" is a roster voter whose history columns do not record that election:

| Election | On the roster | In the history | Both | Roster only | Roster-only share |
|---|---:|---:|---:|---:|---:|
| November 2023 | 60,832 | 123,303 | 60,547 | 285 | 0.47% |
| March 2024 primaries | 131,814 | 131,630 | 131,147 | 667 | 0.51% |
| May 2024 local | 50,007 | 49,843 | 49,757 | 250 | 0.50% |
| December 2024 runoff | 18,623 | 18,584 | 18,492 | 131 | 0.70% |
| November 2024 general | 434,907 | 437,025 | 433,936 | 971 | 0.22% |
| May 2025 local | 16,364 | 16,457 | 16,364 | 0 | 0.00% |
| November 2025 | 211,515 | 211,243 | 210,855 | 660 | 0.31% |
| March 2026 primaries | 256,510 | 257,947 | 256,203 | 307 | 0.12% |
| May 2026 local | 12,051 | 12,035 | 12,000 | 51 | 0.42% |
| May 2026 primary runoff | 93,811 | 93,802 | 93,406 | 405 | 0.43% |

- **Mean roster-only share: 0.37%.** This is the rate at which the history columns miss a voter who did vote, and it is what sets the uncertainty on the ten-year group (section 8).
- The November 2023 history count is twice the roster count because that roster ZIP has no Election Day file. The December 2025 runoff is left out of the table because the lists have no column for it; all 7,216 of its voters, 6,813 of them G26 voters, come from the roster alone.

**The three history lists against each other**, counting only elections held before a list was downloaded and only voters present on both lists compared:

| Lists compared | Voters on both | Elections compared | Cells that differ | Share |
|---|---:|---:|---:|---:|
| 2026-07-06 vs 2025-10-25 | 483,904 | 38 | 3,280 | 0.018% |
| 2026-07-06 vs 2024-10-24 | 467,559 | 35 | 4,312 | 0.026% |
| 2025-10-25 vs 2024-10-24 | 467,900 | 36 | 448 | 0.003% |

The differences are concentrated in the July 2020 special election, where the July 2026 export disagrees with the 2024 and 2025 exports for about 1,400 voters while those two agree with each other. Using all three lists together, as this review does, counts a vote that any one of them records, so a single export dropping entries does not hide a vote.

**Deceased-voter list.** The Elly (theelectorlist.com) list of May 1, 2026 contributes 556 VUIDs. None is in the ten-year group and none is in the 24,972.

## 7. Records that were set aside

**Registration dates that are not credible (15 records, section D3).** The effective registration date is earlier than the voter's 17th birthday. In several the date equals or nearly equals the voter's birth date — a 1925 date for a voter born in 1982, a 2003 date for a voter who was 23 on Election Day. 12 of the 15 would otherwise have fallen in the ten-year group, and all 15 in the 24,972. They are excluded from every count in this report; what they show is a data-entry problem in the registration date field, not a voting problem.

**New Texas VUIDs with old registration dates (3 records, section D4).** Three voters have a VUID in the 33xxxxxxxx range, which the earlier review identifies as the newest numbering range for voters first registered in Texas recently, together with an effective registration date on or before November 3, 2016. The two facts contradict each other. These three are counted in the main groups, because the registration date is consistent with their date of birth; the VUID range is noted as a further sign that the date may be wrong.

**Ten-year candidates that could not be checked (40 records, section D2).** These voters are registered by November 3, 2016 and have no roster vote from November 2023 onward, but they are on none of the three registrar history lists, so there is no record of their 2016-2022 voting either way. They are reported but not counted.

## 8. Limitations

- **This review reports patterns that need checking, not findings of wrongdoing.** A registered voter who does not vote for ten years and then turns out for a general election is behaving legally, and not unusually.
- **2016 to 2022 rests on the registrar's history alone.** Travis roster ZIPs are available from November 2023 onward; of the 40 elections in the ten-year window, the 27 held before November 2023 can only be checked in the history columns. The roster comparison in section 6 puts the rate at which those columns miss a voter who did vote at about 0.37% per election. For the 1,470, that implies on the order of a handful who did vote in a 2016-2022 election that the history does not record. Requiring agreement across all three history lists narrows the group to 1,226 and reduces that risk further.
- **Only Travis County votes are visible.** A voter registered in Travis who voted somewhere else — in another Texas county on a limited ballot, or after moving and returning — appears here as not voting. The earlier review found that 18-28% of its non-returning primary voters had voted in another of the 50 largest Texas counties. The other-county rosters were not re-examined for this review, so some of the 24,972, and some of the 227 ten-year voters who appear on Travis lists only from July 2026, may have voted elsewhere.
- **The effective registration date is the county's.** It is the date of the voter's current Travis registration, and the earlier review notes that a voter who moved from another Texas county may have an earlier voting record there. 1,401 of the 1,470 carry the same date on every source that records one, and 1,233 were already on the October 2024 Travis list, but the date cannot be verified against TEAM's own history.
- **Registration lists end November 16, 2026.** Voters whose records changed after that date are described as they stood then.
- **December 2025 runoff.** The registrar's lists have no column for it, so its voters come from the roster ZIP alone: 7,216 voters, 6,813 of whom also voted in G26. A voter whose only vote in the ten-year window was in that runoff and who is missing from that ZIP would be misclassified here.
- **Ages and dates of birth** come from the November 2, 2026 OLRV, which 548,802 of the 548,831 G26 voters are on. Ages are reported only as counts.
- **Elections before 2016** are identified by the registrar's column codes. The codes give the year and kind of election but not an exact date for elections before March 2016, so a voter's last recorded vote before 2016 is reported by year.
