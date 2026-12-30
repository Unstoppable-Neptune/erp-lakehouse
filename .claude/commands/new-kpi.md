Add KPI `$ARGUMENTS`: define it in one sentence (numerator, denominator, time window, grain), find which facts and
conformed dimensions provide it (dw_model.py bus matrix), add or extend the mart in `marts_sql`, add a QC test that
recomputes it independently from silver, render SQL, run the tests. Use the dw-modeler agent for model changes.
