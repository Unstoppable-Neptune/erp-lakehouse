Add ERP source table `$ARGUMENTS` to the pipeline.
1. Inspect it: use the Databricks SQL MCP server (`DESCRIBE TABLE EXTENDED erp-demo.erp_src.$ARGUMENTS`, row count,
   max(updated_at), distinct counts of candidate keys, rows changed per day) to decide tier and load_mode.
2. Add the registry entry (pk, typed columns, watermark_column, cluster_by, data_products) and explain the tier choice.
3. Extend tools/synthetic_erp.py; run `pytest tests/test_contracts_and_ingest.py -q`.
4. If it feeds a silver dataset or DW entity, hand over to the dw-modeler agent.
5. Finish with the pipeline-reviewer agent.
