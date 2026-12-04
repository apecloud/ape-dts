DROP DATABASE IF EXISTS struct_composite_fk_test;
CREATE DATABASE struct_composite_fk_test DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE struct_composite_fk_test.a_parent (
  a INT NOT NULL,
  b INT NOT NULL,
  PRIMARY KEY (a, b)
) ENGINE=InnoDB;

CREATE TABLE struct_composite_fk_test.child (
  id INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  PRIMARY KEY (id),
  KEY idx_parent (y, x),
  CONSTRAINT fk_parent FOREIGN KEY (y, x) REFERENCES struct_composite_fk_test.a_parent (a, b)
) ENGINE=InnoDB;
