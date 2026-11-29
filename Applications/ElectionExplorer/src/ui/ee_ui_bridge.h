/**
 * @file ee_ui_bridge.h
 * @brief Between the bridge files only (ee_ui_results.c and ee_ui_cvr.c), in the engine's types.
 *        The windows' code never includes it: they see ee_ui_results.h and ee_ui_cvr.h.
 */
#ifndef EE_UI_BRIDGE_H
#define EE_UI_BRIDGE_H

#include "ee_results.h"
#include "ee_ui_cvr.h"

#ifdef __cplusplus
extern "C"
{
#endif

    /**
     * The CVR's tabulation as results, for a Compare with a results window (Windows'
     * Cvr_BuildResults): every record, or the filter's with @p filtered (while a rule is on);
     * per precinct when the CVR has a Precinct column (its value filed under the precinct of
     * @p names it stands for, EeResults_MatchPrecinctName: Hart's "315BS14" counts for 315; a
     * blank one under "(blank)"), else the totals; write-ins merged with @p merge_writeins; the
     * ballots are the records, or a multi-card CVR's first cards. @p out is initialized first;
     * free it with EeResults_Clear. Returns FALSE when out of memory.
     */
    BOOL EeUiCvr_BuildResults(const EeUiCvr *c,
                              int filtered,
                              int merge_writeins,
                              const EeResults *names,
                              EeResults *out);

    /** 1 when the records are ballot cards (Windows' cw->multi_card). */
    int EeUiCvr_MultiCard(const EeUiCvr *c);

#ifdef __cplusplus
}
#endif

#endif /* EE_UI_BRIDGE_H */
