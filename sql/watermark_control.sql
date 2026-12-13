-- Execute once in a dedicated development database.
CREATE TABLE dbo.pipeline_watermark(entity varchar(20) PRIMARY KEY, watermark_value datetime2(6) NOT NULL);
INSERT dbo.pipeline_watermark VALUES ('customers','1900-01-01'),('products','1900-01-01'),('orders','1900-01-01');
CREATE TABLE dbo.raw_batch(batch_id varchar(100) PRIMARY KEY, raw_path nvarchar(1000) NOT NULL, processing_status varchar(20) NOT NULL DEFAULT 'PENDING', registered_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
GO
CREATE PROCEDURE dbo.register_raw_batch @batch_id varchar(100), @raw_path nvarchar(1000), @customers_old datetime2(6), @customers_new datetime2(6), @products_old datetime2(6), @products_new datetime2(6), @orders_old datetime2(6), @orders_new datetime2(6) AS
BEGIN
 SET NOCOUNT ON; SET XACT_ABORT ON;
 BEGIN TRAN;
 IF EXISTS(SELECT 1 FROM dbo.raw_batch WITH (UPDLOCK,HOLDLOCK) WHERE batch_id=@batch_id) THROW 50001,'Batch already registered; recover existing raw batch',1;
 IF @customers_new < @customers_old OR @products_new < @products_old OR @orders_new < @orders_old THROW 50002,'Invalid bounds',1;
 UPDATE dbo.pipeline_watermark SET watermark_value=@customers_new WHERE entity='customers' AND watermark_value=@customers_old;
 IF @@ROWCOUNT<>1 THROW 50003,'Customer watermark conflict',1;
 UPDATE dbo.pipeline_watermark SET watermark_value=@products_new WHERE entity='products' AND watermark_value=@products_old;
 IF @@ROWCOUNT<>1 THROW 50004,'Product watermark conflict',1;
 UPDATE dbo.pipeline_watermark SET watermark_value=@orders_new WHERE entity='orders' AND watermark_value=@orders_old;
 IF @@ROWCOUNT<>1 THROW 50005,'Order watermark conflict',1;
 INSERT dbo.raw_batch(batch_id,raw_path) VALUES(@batch_id,@raw_path);
 COMMIT;
END;
