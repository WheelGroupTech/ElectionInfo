# Travis County 2026 ePollbook Check-in Review: Districts, Rosters and Registration Lists

**Elections:** March 3 primary (P26), May 2 local (L26), May 26 primary runoff (PR26), November 3 general (G26)  
**Date:** December 22, 2026  
**Prepared by:** Daniel M. Teal

## 1. Summary

1. **The district columns in all four check-in exports are Tarrant County's districts, not Travis County's.** No check-in in any of the four files shows the correct US Congress, state senate, state house or State Board of Education district. This affects all 901,678 check-ins that carry a district label.
2. **The precinct and ballot style columns are not affected by that error.** The check-in precinct equals the published roster precinct for every matched voter in all four elections.
3. **A small number of voters were checked in under the wrong precinct for their address:** 147 check-ins (133 voters), 112 of them corroborated by a second source. 56 of the 147 (39 of the 112) involve a different congressional district. Most trace to the registration errors already reported in the November 8, 2026 precinct change review.
4. **41 accepted G26 check-ins at Bee Cave City Hall on October 29 are missing from the published roster**, from the state's daily roster files, and from the voter history the county published on December 1.
5. **Two voters were recorded under another voter's name** (one in P26, one in G26). In each case the other voter later had to vote provisionally.

## 2. The district labels belong to Tarrant County

| Office | Labels in the check-in exports | Travis County's actual districts |
|---|---|---|
| US Congress | 6, 12, 24, 25, 26, 33 | 10, 11, 27, 37 |
| State Senate | 9, 10, 12, 22 | 14, 21, 25 |
| State House | 90–99, 101 | 19, 46–51 |
| State Board of Education | 11, 13 | 5 |
| Justice of the Peace | 1–8 | 1–5 |
| Commissioner | 1–4 | 1–4 |

**Check-ins whose label equals the district the adopted 2025 plan gives for the voter's check-in precinct:**

| | P26 | L26 | PR26 | G26 |
|---|---:|---:|---:|---:|
| Check-ins | 267,179 | 12,047 | 89,796 | 534,376 |
| District label blank | 7 | 1 | 0 | 1,712 |
| US Congress correct | **0** | **0** | **0** | **0** |
| State Senate, State House, SBOE correct | **0** | **0** | **0** | **0** |
| Commissioner number matches | 198,115 | 117 | 64,102 | 299,913 |
| JP number matches | 65,982 | 10 | 26,653 | 116,058 |

The commissioner and JP matches are coincidence: both counties number them from 1. Comparing the labels with each voter's own districts on the registration list, instead of the precinct plan, also gives zero matches for the other four offices.

**Why Tarrant.** The labels use 35 different congressional/state house pairs. Tarrant's November 2020 results by precinct contain exactly those 35 pairs, no more and no fewer. Tarrant's 2022 and 2024 results contain only 15 and 24 of them, so the labels appear to be Tarrant's pre-2022 districts. (Uncontested races are absent from results files, so the 2022 and 2024 counts are minimums.)

**Example of the scrambling (G26).** Registration-list congressional district against the check-in label:

| List says | Label 6 | Label 12 | Label 24 | Label 25 | Label 26 | Label 33 |
|---|---:|---:|---:|---:|---:|---:|
| CD 10 | 48,186 | 16,458 | 29,408 | 2,011 | 11,097 | 18,892 |
| CD 11 | 20,501 | 15,438 | 13,915 | 717 | 4,646 | 8,650 |
| CD 27 | 9,760 | 15,443 | 6,822 | 0 | 1,160 | 3,627 |
| CD 37 | 72,578 | 88,986 | 40,967 | 1 | 13,934 | 85,359 |

There is no consistent translation from a label to a real district, so the columns cannot be repaired by renaming.

**What drives the label.** It depends on the voter's precinct split (such as 267.2), not on the voter. Within an election, at least 99.998% of matched check-ins in a split share one set of labels. The label for the same split changes between elections:

- 758 of the 866 splits seen in both P26 and G26 changed labels, 487 of them the congressional label.
- 127,225 of the 225,906 voters who checked in for both elections at the same address and precinct were given a different congressional label the second time.

This looks like a lookup by an internal split number, reassigned for each election, against a district table left over from a Tarrant setup. That mechanism is an inference; a simple row-for-row alignment of the two counties' lists did not reproduce the labels. The county or its pollbook vendor, Tenex, would have to confirm it.

**Precinct 421 in G26** has no labels at all: all 1,684 of its check-ins are blank.

**Did it affect ballots?** Nothing found here suggests so. The ballot style begins with the check-in precinct on every record that has a valid precinct, apart from 3 unregistered provisional voters in P26 and one check-in in G26. In G26, 965 of 972 splits used a single ballot style, and only 8 check-ins departed from it. Those exceptions had a different address on the final list. The labels should still not be used for any analysis by district.

The registration lists are sound on this point: apart from a few records, every voter's listed districts match the adopted plan for the listed precinct.

## 3. Check-ins compared with the published rosters

| | P26 | L26 | PR26 | G26 |
|---|---:|---:|---:|---:|
| Accepted (non-provisional) check-ins | 266,085 | 12,007 | 89,519 | 529,267 |
| Provisional check-ins | 1,094 | 40 | 277 | 5,109 |
| Voters on the early and Election Day rosters | 266,084 | 12,007 | 89,518 | 529,225 |
| On both | 266,083 | 12,007 | 89,518 | 529,224 |
| Accepted check-in, not on roster | 1 | 0 | 0 | **42** |
| On roster, no accepted check-in | 1 | 0 | 0 | 1 |
| Precinct differs | 0 | 0 | 0 | 0 |

Mail voters do not check in and are outside this comparison.

**The 41 Bee Cave voters.**

- All 41 checked in on device "BEECAVE BACKUP" on October 29 between 4:56 and 6:45 PM. They are every check-in on that device from 4:56 PM to closing.
- The export shows the records were received at 6:48–6:49 AM the next morning, which points to a pollbook that lost its connection and synchronized late, after the October 29 roster was made.
- The county's check-in total for Bee Cave early voting is 17,253. The published daily total is 17,212, a difference of exactly 41. The EMS counted 17,250 ballots there, so the ballots appear to have been counted; what is missing is the public record that these people voted.

**The two swapped identities.** In both cases the roster credits one voter while the export shows a different voter with the same or a similar name:

| | Voter shown in the export | Voter on the roster | What followed |
|---|---|---|---|
| P26, March 3 | 2158994141 (registered in 203, given 105's ballot) | 2215983589 (105) | Second voter made provisional the same evening, "Already Voted" |
| G26, October 19 | 2217451345 (registered in 138, given 246's ballot) | 1213161456 (246) | Second voter made provisional on October 29, "Early Voted" |

In both, the first voter received the second voter's ballot style. The state's roster for October 19 has the right G26 voter.

**Duplicate accepted check-ins** (one voter each): 2122751837 in P26, 2135896725 in PR26 (also listed twice on the roster), and 1130790938 in G26 (twice, nine minutes apart).

## 4. Check-ins compared with the registration lists

| | P26 | L26 | PR26 | G26 |
|---|---:|---:|---:|---:|
| Check-ins with a VUID | 266,478 | 12,024 | 89,718 | 530,282 |
| Found on the county lists used | 266,178 | 12,024 | 89,710 | 530,221 |
| Precinct equals the list | 266,016 | 12,021 | 89,678 | 528,565 |
| Precinct differs | 162 | 3 | 32 | 1,656 |

**Most precinct differences are not errors.**

- **G26:** for 1,630 of 1,655 voters, the check-in precinct equals the voter's precinct in the pollbook load current on the day they voted. All but one match some load; the exception is the swapped voter in section 3.
- **P26:** 30 voters show the same address as the list but a different precinct. Later lists show that most had moved. The pollbook used the new precinct while the export still printed the old address.
- Of the 369 VUID check-ins on no county list used, 348 are on the corresponding OLRV.

### 4.1 Voters checked in under a precinct that does not match their address

Each check-in address was matched to the county's address master (`AdMas`, read December 22, 2026), which follows the adopted plan. Voters whose later registration shows a different address were set aside as movers, and buildings the address master places in more than one precinct were not counted.

"Corroborated" means the voter was already confirmed in the November 8 review, or a later county list moved the same address to the correct precinct.

| | P26 | L26 | PR26 | G26 | Total |
|---|---:|---:|---:|---:|---:|
| **Wrong precinct for the address** | 20 | 2 | 9 | 116 | **147** |
| — corroborated | 10 | 2 | 7 | 93 | **112** |
| At least one district differs | 15 | 2 | 8 | 101 | 126 |
| US Congress differs | 14 | 0 | 6 | 36 | **56** |
| — corroborated | 7 | 0 | 5 | 27 | **39** |
| State House differs | 7 | 0 | 4 | 76 | 87 |
| State Senate differs | 0 | 0 | 0 | 19 | 19 |
| Commissioner differs | 10 | 0 | 6 | 73 | 89 |
| JP differs | 8 | 2 | 6 | 75 | 91 |

These are check-ins; they represent 133 different voters, 49 of them with a different congressional district. In most cases the check-in repeats the precinct on the registration list, so the error came from registration, not the poll worker. Because the ballot style follows the precinct, these voters were probably given a ballot for districts they do not live in. That should be confirmed against the county's ballot records.

**Largest groups:**

| Address | ZIP | Used | Correct | Where |
|---|---|---:|---:|---|
| 7631, 7880 and 8000 US 290 | 78736 | 121, 131 | 357 | G26. The east-side address was used for west-side voters |
| 3501 FM 620 | 78738 | 370 | 292 | G26. North instead of south |
| 1007 Congress Ave | 78704 | 300 | 411 | G26. North instead of south |
| 5 Lost Meadow Cv | 78738 | 376 | 374 | L26, PR26 and G26. Never corrected during 2026 voting |
| 422 E Riverside Dr | 78704 | 411 | 303 | P26, PR26 and G26. Mostly not corroborated; needs county review |
| Oak Ridge Dr, Valley View Dr | 78660 | 322, 324 | 173 | P26 and PR26. New in this review; some since corrected |

## 5. Requested actions

1. **District table:** Travis County and Tenex should replace the district table, reissue the four exports, and state whether any county report used those columns.
2. **Bee Cave:** add the 41 October 29 voters to the G26 roster and their voting history, and check for other late-synchronizing devices.
3. **Swapped identities:** correct the P26 and G26 rosters, and confirm how the two provisional ballots were handled.
4. **Wrong precincts:** check the 147 check-ins against ballot records, and correct the addresses that are still wrong.

## 6. Data and limits

- **Check-ins:** `ePollbook_Reports/TX_Travis_County`, four exports. **Rosters:** the last county ZIP for each election, plus the state's G26 daily files.
- **Registration:** county lists of Feb 18, Mar 14, Apr 20, May 4, May 18, Oct 20 and Nov 9, 2026; the P26, PR26 and G26 OLRVs; every G26 pollbook load. Lists of Jun 15 and Dec 14 were used to identify movers.
- **Districts:** the adopted 2025 precinct shapefile. See `Travis_County_2025_Precinct_Change_Review_2026-11-08.md`.
- **Unmatched addresses:** 8,767 check-ins could not be matched to the address master and 2,679 are at buildings or addresses it places in more than one precinct. Neither group was tested. The largest is 8701 Bluffstone Cove (precinct 266 or 285), with 166 G26 check-ins.
- **Address master:** it is current, not a snapshot from each election. The 35 uncorroborated cases rest on it alone.
- **Companion files:** `..._Records.csv` lists the 147 wrong-precinct check-ins and the 42 missing from the roster. `..._Split_Labels.csv` lists each split's labels beside its real districts, by election.
