-- Execute Batch 1 and Batch 2 separately, with a successful extraction between them.
INSERT dbo.customer_events(customer_id,city,region,operation,event_version,effective_date) VALUES (101,'Toronto','Ontario','INSERT',1,'2025-01-01'),(102,'Pickering','Ontario','INSERT',1,'2025-01-01');
INSERT dbo.product_events(product_id,product_name,operation,event_version) VALUES(1,'Keyboard','INSERT',1);
INSERT dbo.order_events(order_id,order_line_id,customer_id,product_id,order_date,quantity,unit_price,operation,event_version) VALUES(501,1,101,1,'2026-11-25',2,20,'INSERT',1),(502,1,102,1,'2026-11-26',1,20,'INSERT',1);
GO
-- BATCH 2: execute only after batch 1 is extracted and processed.
INSERT dbo.customer_events(customer_id,city,region,operation,event_version,effective_date) VALUES(101,'Whitby','Ontario','UPDATE',2,'2026-12-01'),(103,'Oshawa','Ontario','INSERT',1,'2026-12-01');
INSERT dbo.product_events(product_id,product_name,operation,event_version) VALUES(1,'Keyboard','UPDATE',2);
INSERT dbo.order_events(order_id,order_line_id,customer_id,product_id,order_date,quantity,unit_price,operation,event_version) VALUES(502,1,102,1,'2026-11-26',1,20,'DELETE',2),(503,1,101,1,'2026-12-01',3,20,'INSERT',1);
