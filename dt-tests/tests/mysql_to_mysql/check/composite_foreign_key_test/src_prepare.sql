DROP DATABASE IF EXISTS check_composite_fk_test;
CREATE DATABASE check_composite_fk_test DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE check_composite_fk_test.parent (
  a INT NOT NULL,
  b INT NOT NULL,
  PRIMARY KEY (a, b),
  UNIQUE KEY uk_a (a)
) ENGINE=InnoDB;

CREATE TABLE check_composite_fk_test.child (
  id INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT fk_match FOREIGN KEY (x, y) REFERENCES check_composite_fk_test.parent (a, b),
  CONSTRAINT fk_diff FOREIGN KEY (y, x) REFERENCES check_composite_fk_test.parent (a, b)
) ENGINE=InnoDB;
