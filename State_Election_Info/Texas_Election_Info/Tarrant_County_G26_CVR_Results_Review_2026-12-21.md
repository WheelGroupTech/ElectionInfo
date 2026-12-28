# Tarrant County November 2026 General Election: CVR, Audit Log and Official Results Compared

**Election:** November 3, 2026 Joint General and Special Election (G26)\
**County:** Tarrant County, Texas (Hart Verity)\
**Date:** December 21, 2026; updated December 22, 2026 with the county's 12/4/2026 "Central EV" export, the VerityCount audit log and the county's location, precinct and reconciliation reports

**Data:**

- **Official results** (`Election_Results/TX_Tarrant_County/`):
  - `G26_cumulative.pdf`, 21 pages, "Official Results", run 11/17/2026 8:04 AM;
  - Clarity downloads `G26_summary.zip`, `G26_detailtxt.zip`, `G26_detailxml.zip`, `G26_detailxlsx.zip`, stamped 11/17/2026.
- **Cast vote records** (`Election_CVRs/TX_Tarrant_County/`): five Hart CVR export zips made 11/20 and 11/21/2026 (mail, early voting parts 1 to 3, Election Day), and the five matching "CVR Report" PDFs (about 2.21 million pages).
- **Central EV export** (same folder, added 12/22/2026): `G26 CVRExport-12-4-2026 09-03-18 AM.zip` and `G26 Central EV CVR Report-12-4-2026 09-06-51 AM.pdf` (8,070 pages).
- **Audit log** (`Audit_Logs/TX_Tarrant_County/`, added 12/22/2026): `G26 1126 VerityCount2-7-7-A_Audit Log Report-11-4-2026 10-48-41 AM_Redacted.pdf`, 379 pages, 6,040 rows, printed 11/4/2026 10:48 AM.
- **County reports** (tarrantcountytx.gov, read 12/21/2026):
  - `Early_Voting_Daily_Totals.pdf`, in-person check-ins by site, 10/30/2026;
  - `1126_EV_Audit_Report.pdf`, early voting reconciliation by site, certified 11/20/2026;
  - `Provisional_Counts_Report.pdf`, provisional ballots accepted and rejected.

- **Further county reports** (added 12/22/2026):
  - `G26 EV_Locations_Cumulative_Reports.pdf`, 1,500 pages, votes by early voting site, run 11/4 and 11/5/2026;
  - `G26 ED_Locations_Cumulative_Reports.pdf`, 6,690 pages, votes by Election Day site, run 11/6/2026;
  - `G26 precinct results.pdf`, 11,872 pages, run 12/9/2026;
  - `1126_ED_Audit_Report.pdf`, Election Day reconciliation by site, certified 11/20/2026;
  - `1126_EV_Sched.pdf` and `1126_Vote_Center_Locations.pdf`, hours and addresses. They have no counts.

This review compares counts only. No voter identity is in the results or CVR files.

## 1. Summary

- **The CVRs are 914 ballots short of the official results: 734,015 against 734,929.** All of the missing ballots are early votes.

  | | Official results | November zips | Central EV zip | All CVR zips | Missing |
  |---|---:|---:|---:|---:|---:|
  | Mail | 23,065 | 23,065 | 0 | 23,065 | 0 |
  | Early voting | 574,119 | 570,553 | 2,652 | 573,205 | 914 |
  | Election Day | 137,745 | 137,745 | 0 | 137,745 | 0 |
  | **Total** | **734,929** | **731,363** | **2,652** | **734,015** | **914** |

- **The Central EV export fills the gap at three early voting sites (section 3).** The November zips were 3,566 ballots short. Of those, 2,666 were at City of Arlington South Service Center, Southlake Town Hall and Chisholm Trail Community Center, measured against the county's check-in counts. The new export has 2,652 ballots from those three sites, scanned on a central scanner. The county's location report names all three groups and has the same votes.
- **The audit log agrees with the CVRs and the results (section 6).** It was printed the morning after the election, before provisional and late mail ballots were added. Of the 338 drives it shows as saved, 337 match the CVRs.
- **The 914 missing ballots are very likely two groups:**
  - 101 limited ballots, on one central drive that is in the audit log but in no CVR export;
  - 813 early provisional ballots, added after the log was printed. The county accepted 819.
- **The county's location and precinct reports agree with the CVRs and the results (section 7),** contest by contest, apart from write-in handling and ballots whose site is unreadable in a CVR PDF.
- **Mail and Election Day match the results vote for vote,** in every contest and precinct, except for write-in votes (section 4).
- **No CVR total is higher than the results** for any choice in any precinct, and no contest has a different leader. The ballots still missing do not change any outcome in this comparison.
- **The Part 2 CVR Report PDF leaves out Grapevine Public Library:** 17,564 ballots. The Part 2 zip does have them, and the Central EV export does not add them to a PDF (section 5).
- **All the results files agree with each other,** apart from how three contests count undervotes (section 4).

**Questions for the county:**

1. **The three sites:** why were about 900 ballots from each of City of Arlington South Service Center, Southlake Town Hall and Chisholm Trail Community Center scanned centrally, and why were they left out of the November exports?
2. **The 101 limited ballots:** can the county confirm that the central drive `P,DMEQ%H9UZ#LHBUE56544`, saved at 6:33 PM on election night, holds 101 limited ballots, and export its CVRs? Why are they reported under regular precincts instead of the limited ballot precincts?
3. **Early provisional ballots:** can the CVRs for the 819 accepted early voting provisional ballots be exported? The Election Day export has a polling place `ED PROV`; the early voting exports, including Central EV, have nothing similar.
4. **Final audit log:** can the county provide a VerityCount audit log printed after the final canvass? It would show what was added after 11/4.
5. **Grapevine:** please reissue the Part 2 CVR Report PDF with Grapevine Public Library.

## 2. How the comparison was done

- Every XML sheet in the six zips was read: 829,216 sheets. No CVR ID appears twice.
- Ballots are counted as sheets numbered 1.

  | Export | Sheets | Ballots |
  |---|---:|---:|
  | Mail | 46,765 | 23,065 |
  | Early voting part 1 (AA to DH) | 181,079 | 178,897 |
  | Early voting part 2 (EO to RVO) | 261,297 | 224,884 |
  | Early voting part 3 (SG to WSPL) | 185,355 | 166,772 |
  | Election Day | 151,954 | 137,745 |
  | Central EV (12/4/2026) | 2,766 | 2,652 |
  | **Total** | **829,216** | **734,015** |

- Votes were totaled by contest, choice, vote type and precinct, and compared with the Clarity detail XML (118 contests).
- Election Explorer's own comparison of the five November zips gives the same ballot totals and the same 3,566 shortfall. It was not rerun with the Central EV zip.
- The ballots reported under limited (1,405), federal (455) and `FSS`/`FSC` (4) precinct codes match the results exactly. Another 101 limited ballots are probably reported under regular precincts (section 3).

## 3. The missing early ballots

### The three short sites

The zips do not name a polling place. The November CVR Report PDFs do, so each CVR was matched to its PDF page by CVR ID and counted by site. The Central EV PDF leaves the polling place blank, so its ballots were matched to sites by precinct, and then confirmed with the county's location report (below).

| Early voting site | County check-ins | November CVRs | Central EV CVRs | Total CVRs | Difference |
|---|---:|---:|---:|---:|---:|
| City of Arlington South Service Center | 18,100 | 17,149 | 947 | 18,096 | -4 |
| Southlake Town Hall | 18,604 | 17,702 | 896 | 18,598 | -6 |
| Chisholm Trail Community Center | 9,699 | 8,886 | 809 | 9,695 | -4 |
| All other sites (44) | 525,547 | 525,411 | 0 | 525,411 | -136 |
| **In person, regular** | **571,950** | **569,148** | **2,652** | **571,800** | **-150** |

- **The county counted these ballots.** Its reconciliation, which includes provisional ballots, lists 18,114 votes cast at Arlington South, 18,632 at Southlake and 9,708 at Chisholm Trail. Those are 18, 34 and 13 above the CVR totals.
- **A small difference is normal.** The county explains a few ballots per site as voters who left without casting a ballot and duplicate check-ins.
- **Some part 2 sites look 10 to 50 short,** but 337 ballots in that PDF have no readable polling place. That accounts for most of it.

### What the Central EV export is

- **All 2,652 ballots are early votes from one central scanner,** serial `D2100270506`. The PDF and the zip hold the same CVR IDs, and none of them is in the November zips.
- **The ballots are on three drives, one for each short site.** The PDF gives a "Device Data Id" for each drive. The table compares each drive's mix of precincts with the November ballots of every large early voting site (1 is a perfect match).

  | Device Data Id | Ballots | Best match | Similarity | Next best site |
  |---|---:|---|---:|---:|
  | `OF}+BY-#FS1;MY_)F7Q%H9` | 947 | City of Arlington South Service Center | 0.98 | 0.29 |
  | `U^IB6NDA37VB34Q~,1D5]W` | 896 | Southlake Town Hall | 0.99 | 0.21 |
  | `A_9PIPN+#&76S7{'7@#%=C` | 809 | Chisholm Trail Community Center | 0.97 | 0.44 |

- **The counts agree too.** The three drives are within 4 to 6 ballots of what each site was missing.
- **The audit log confirms the drives and one of the sites.** It lists the same three drive IDs with the same ballot counts. A county report filter named "CTC EV Cumulative" selects Chisholm Trail and central batches 1 to 5 and 12, which are exactly the batches on the 809-ballot drive.
- **The county's location report confirms all three sites.** It has separate reports titled "Central Arlington South Service Center EV" (947 ballots), "Central Southlake Town Hall EV Cumulative" (896) and "Central Chisholm Trail Community EV Cumulative" (809). Every vote and undervote count in them equals the CVRs on the matching drive, leaving out the three contests with write-in candidates.
- **What is not known:** no file says why these ballots were scanned centrally.

### The 914 ballots still missing

- **They are spread thinly:** 410 precincts, with at most 10 in any one (2155, 3240 and 4178). Of the 482 precincts that were short in November, 72 are now complete.
- **They do not point to one site.** Their mix of precincts is closest to early voting as a whole.
- **101 are very likely limited ballots.** A limited ballot is for a voter who recently moved from another Texas county, and has only the contests both counties share. Three things point to this:
  - **The count.** The county's reconciliation lists 1,506 limited votes cast. The CVRs and the location report have 1,405, which is 101 fewer.
  - **The drive.** The audit log shows a central drive of exactly 101 ballots, counted on election night, with no polling place. Its ID is not in the mail, Election Day or Central EV PDF. The early voting part 1 to 3 PDFs were not searched for the ID, but all their ballots match other drives in the log.
  - **The votes.** The missing ballots have normal undervotes in statewide contests, but about 100 more than expected in countywide contests.

  | Contest | Missing ballots | Undervotes | Expected at the usual early voting rate |
  |---|---:|---:|---:|
  | Attorney General (statewide) | 914 | 14 | 8 |
  | Railroad Commissioner (statewide) | 914 | 22 | 15 |
  | County Judge (countywide) | 914 | 122 | 20 |
  | District Clerk (countywide) | 914 | 127 | 26 |
  | Criminal District Attorney (countywide) | 914 | 129 | 24 |

- **They are reported under regular precincts.** The limited ballot precinct codes in the results hold only the other 1,405.
- **The other 813 are very likely early provisional ballots.** They were added after the log was printed, and the county accepted 819. Election Day has a similar small difference: 368 accepted, 366 in the CVRs.
- **What is not proven:** no file labels the 101-ballot drive as limited, or lists the 813 as provisional.

## 4. Votes

**Mail and Election Day:** of 395,168 contest, choice and precinct counts, 244 differ. All 244 are in the three contests with write-in candidates: U.S. Senator, Governor and Lieutenant Governor.

- **Most write-ins in the CVRs are not resolved.** The mail export names the candidate or marks the write-in rejected. The early and Election Day exports mark every write-in `Unresolved`, so the certified write-in candidates have no votes there.
- **Some write-ins were credited to a candidate on the ballot.** On Election Day, James Talarico has 5 more votes in the results than in the CVRs, and Gina Hinojosa has 3 more. The audit log shows staff assigning some write-ins to both of them.
- **With write-ins included, mail and Election Day balance exactly** in every contest: undervotes, overvotes and credited write-ins all agree with the cumulative PDF.

**Undervotes differ between the two official reports in the same three contests.** The cumulative PDF counts a write-in for nobody on the certified list as an undervote. Clarity leaves it out.

| Contest | Cumulative PDF | Clarity | Difference |
|---|---:|---:|---:|
| U.S. Senator | 4,667 | 3,505 | 1,162 |
| Governor | 3,451 | 3,012 | 439 |
| Lieutenant Governor | 6,762 | 6,518 | 244 |

**Early voting:** with the Central EV ballots added, the CVRs are still lower in 224 of 231 choices, because of the 914 missing ballots. In the 72 precincts that are now complete, the votes match the results except in the same three write-in contests. Examples:

| Contest | Choice | Missing in November | In Central EV | Still missing |
|---|---|---:|---:|---:|
| U.S. Senator | James Talarico | 2,381 | 1,795 | 586 |
| U.S. Senator | Ken Paxton | 1,173 | 833 | 340 |
| Governor | Gina Hinojosa | 2,298 | 1,746 | 552 |
| Governor | Greg Abbott | 1,235 | 881 | 354 |
| County Judge | Alisa Simmons | 2,209 | 1,724 | 485 |
| County Judge | Tim O'Hare | 1,187 | 880 | 307 |

These include a few resolved write-ins in the first two contests.

## 5. The CVR Report PDFs compared with the zips

- **The mail, part 1, part 3 and Election Day PDFs hold the same CVRs as their zips,** by ID.
- **The Central EV PDF agrees with its zip:** the same 2,766 sheets, precincts, contests and choices. Seven write-ins were not compared.
- **The part 2 PDF is missing 18,034 sheets (17,564 ballots).** They are the Grapevine ballots: the site is the only one absent from the PDF, it had 17,571 check-ins, and the sheets come mostly from precincts 3035, 3396, 3114, 3361 and 3321.
- **The printed votes in the November PDFs agree with the zips.** For 802,707 of the 808,416 sheets in both, the contests and choices are the same. The other 5,709 have dropped or garbled text in the PDF. No readable choice contradicts its zip.
- **Some part 2 pages are damaged:** 404 CVRs have no readable precinct, polling place or device.
- **The reports are headed "Unofficial",** although they were run after the 11/17 official results. They show the same total, 734,929 ballots cast.

## 6. The VerityCount audit log

The log covers 9/12/2026 to 11/4/2026 10:48 AM. Ballots are counted from the "vDrive saved" rows of the official task, `1126`.

### Ballots

| | Audit log (11/4) | CVRs | Difference |
|---|---:|---:|---:|
| Early voting, by site | 570,553 | 570,553 | 0 |
| Early voting, three central drives | 2,652 | 2,652 | 0 |
| Election Day, by site | 137,379 | 137,379 | 0 |
| Election Day provisional (`ED PROV`) | not loaded yet | 366 | 366 |
| Mail, two drives (18,900 and 3,702) | 22,602 | 22,602 | 0 |
| Mail, later drive | not loaded yet | 463 | 463 |
| Central drive, probably limited ballots | 101 | 0 | -101 |
| **Total** | **733,287** | **734,015** | **728** |

- **The official total is 1,642 above the log:** 463 mail, 366 Election Day provisional, and 813 early counting the 101-ballot drive as early voting.
- **Each drive matches the CVRs by ballot count.** At 17 early voting sites the match includes the 337 ballots whose polling place is unreadable in the part 2 PDF.
- **Grapevine is confirmed.** The log has 17,564 ballots for Grapevine Public Library, the number found only in the part 2 zip.

### Timing

- **No results report was exported before 7 PM.** Early voting drives were read from 4:10 PM on Election Day, and tabulation started at 6:47 PM. The first results report was exported at 7:02 PM.
- **A cumulative report preview started loading at 6:55 PM** and finished at 7:02 PM.

### Repeat reads and overrides

- **Four drives were read more than once, but each was saved once,** so no ballots were counted twice.
  - Gary Fickes Northeast Courthouse (early voting, 5,199 ballots): the first read was cancelled.
  - New Hope Baptist Church (247): the second read was rejected because it had no additional ballots.
  - Saint Paul Presbyterian Church (427) and House of Prayer & Praise Church (61): each failed validation twice, then was accepted with an authorized override.

### Write-ins

- **The log has 2,499 write-in decisions:** 745 assigned to a candidate and 1,754 rejected. The early and Election Day CVRs have about the same number of write-ins, 2,502 without the Election Day provisional ballots.
- **Most assignments went to certified write-in candidates.** The log also shows 26 assigned to James Talarico, 6 to Ken Paxton, 6 to Gina Hinojosa, and 1 each to Dan Patrick and Vikki Goodwin.

## 7. The county's location, precinct and reconciliation reports

### Votes by location

These reports were run between 11/4 and 11/6/2026, before provisional ballots were added. The three contests with write-in candidates are left out of the comparison, because the CVRs do not resolve most write-ins.

| Report | Ballots | CVRs | Vote and undervote counts |
|---|---:|---:|---|
| Early voting, 48 sites | 570,553 | 570,553 | Same in total; 31 sites the same one by one |
| Early voting, three central groups | 2,652 | 2,652 | Same in all three |
| Election Day, 223 sites | 137,379 | 137,379 | Same at every site |

- **The other 17 early voting sites** are the ones with ballots whose polling place is unreadable in the part 2 PDF (337 ballots). When those ballots are added back, the totals are the same for every choice.
- **Grapevine is confirmed again.** The location report has 17,564 ballots for the site, and the votes are the same as those on the CVRs missing from the part 2 PDF.

### Precinct report

- **The report run on 12/9/2026 matches the 11/17 results:** 734,929 ballots, the same count in all 707 precincts, and the same votes for every choice and vote type.
- **The only differences are undervotes in the three write-in contests,** from the reporting rule described in section 4.

### Reconciliation reports

| | Voters who voted | Votes cast | Difference |
|---|---:|---:|---:|
| Early voting (48 sites) | 574,862 | 574,460 | -402 |
| Election Day (223 sites) | 138,857 | 138,331 | -526 |

- **"Votes cast" here is not the number of ballots counted.** It includes provisional ballots before they were accepted or rejected, so it is higher than the CVR counts: by 1,154 at the early voting sites apart from limited ballots, and by 952 on Election Day. Voters cast 1,223 early and 1,249 Election Day provisional ballots.
- **Limited ballots have the largest early voting gap:** 1,551 voters and 1,506 votes cast. The county notes 1,519 completed and 96 void forms, and voters who left without casting a ballot.
- **John M. Tidwell Middle School had 15 more ballots than voters** on Election Day. The county's explanation includes voters who were not checked in, Denton County voters and a duplicate check-in, and says the judge was dismissed.
- **Most other differences are explained** as voters who left without casting a ballot and duplicate check-ins.
