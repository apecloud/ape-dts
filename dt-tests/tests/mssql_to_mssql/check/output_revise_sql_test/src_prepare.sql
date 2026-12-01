DROP TABLE IF EXISTS [ape_dts].[dbo].[check_revise];
GO
CREATE TABLE [ape_dts].[dbo].[check_revise] (id INT PRIMARY KEY, val INT NULL);
GO
DROP TABLE IF EXISTS [ape_dts].[dbo].[check_revise_identity];
GO
CREATE TABLE [ape_dts].[dbo].[check_revise_identity] (id INT IDENTITY(10, 5) PRIMARY KEY, val INT NOT NULL);
