struct_composite_fk_test
CREATE DATABASE `struct_composite_fk_test` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */

struct_composite_fk_test.a_parent
CREATE TABLE `a_parent` (
  `a` int(11) NOT NULL,
  `b` int(11) NOT NULL,
  PRIMARY KEY (`a`,`b`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin

struct_composite_fk_test.child
CREATE TABLE `child` (
  `id` int(11) NOT NULL,
  `x` int(11) NOT NULL,
  `y` int(11) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_parent` (`y`,`x`),
  CONSTRAINT `fk_parent` FOREIGN KEY (`y`, `x`) REFERENCES `a_parent` (`a`, `b`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
