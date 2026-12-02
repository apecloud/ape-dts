INSERT INTO [ape_dts].[dbo].[check_revise] (id, val) VALUES (1, 10), (2, 20), (3, NULL);
GO
INSERT INTO [ape_dts].[dbo].[check_revise_identity] (val) VALUES (100);
SET IDENTITY_INSERT [ape_dts].[dbo].[check_revise_identity] ON;
INSERT INTO [ape_dts].[dbo].[check_revise_identity] (id, val) VALUES (47, 470);
SET IDENTITY_INSERT [ape_dts].[dbo].[check_revise_identity] OFF;
