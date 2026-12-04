struct_composite_fk_test
CREATE DATABASE `struct_composite_fk_test` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */ /*!80016 DEFAULT ENCRYPTION='N' */

struct_composite_fk_test.a_parent
CREATE TABLE `a_parent` (
  `a` int NOT NULL,
  `b` int NOT NULL,
  PRIMARY KEY (`a`,`b`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin

struct_composite_fk_test.child
CREATE TABLE `child` (
  `id` int NOT NULL,
  `x` int NOT NULL,
  `y` int NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_parent` (`y`,`x`),
  CONSTRAINT `fk_parent` FOREIGN KEY (`y`, `x`) REFERENCES `a_parent` (`a`, `b`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
