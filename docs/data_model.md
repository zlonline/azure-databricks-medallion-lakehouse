# Data model
| Table | Grain | Key |
|---|---|---|
| Bronze | Distinct logical raw payload per batch | batch_id, payload_hash |
| Silver events | One source event version | business key, event_version |
| Silver state | Latest event including tombstones | business key |
| dim_customer | Historical customer version | SHA256(customer_id:event_version) |
| dim_product | Current product | product_id |
| dim_date | Transaction date | yyyyMMdd |
| fact_sales | Order line | order_id, order_line_id |
| Daily / monthly | Date / year and month | period |

Customer validity uses start inclusive, end exclusive; NULL end is current. Deleted customers close the previous interval. An order without exactly one valid dimension match fails Gold. Revenue is quantity times transaction unit price, not current product price.
