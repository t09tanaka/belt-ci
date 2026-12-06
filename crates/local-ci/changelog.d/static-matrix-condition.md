### Added

- `expr::static_matrix_condition` decides an `if:` that reads only `matrix.<key>` of a key the matrix holds, literals, `==`, `!=`, `&&`, `||`, `!` and parentheses, and answers nothing for any other condition.
- `expr::depends_on_matrix_only` tells whether an `if:` is of that form for any key and some matrix value changes its result, for a matrix whose values are not known yet; `expr::constant_matrix_condition` gives the value of one that no matrix value changes (`false`, `matrix.x == 'a' && false`).
