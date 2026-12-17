# scalar_functions

## Overview
Implements `pycypher`'s built-in Cypher scalar-function registry
(`__init__.py`) plus the individual function-category plugins that register
vectorised `pandas.Series`-to-`Series` implementations into it: temporal
functions, math functions, type-conversion functions, generic utility
functions (`coalesce`, `id`, UUIDs, etc.), extended string functions, and
list/trigonometric/math-adjacent "list" functions. `user_functions.py`
additionally lets host applications register their own plain-Python scalar
callables as row-wise, null-propagating Cypher functions.

## Interface
- `ScalarFunctionRegistry`: singleton with `get_instance`,
  `register_function`, `has_function`, `list_functions`, `execute`
  [__init__.py:ScalarFunctionRegistry]
- `FunctionMetadata`: dataclass (`name`, `callable`, `min_args`, `max_args`,
  `description`, `example`) [__init__.py:FunctionMetadata]
- `_register_builtin_functions` registers direct string functions
  (`toUpper`, `toLower`, `upper`, `lower`, `trim`, `substring`, `size`),
  `valueType`, type predicates, map functions, hash/encoding functions, and
  delegates to submodule `register()` calls [__init__.py:_register_builtin_functions]
- `temporal_functions.register`: `date`, `datetime`, `localdatetime`,
  `duration`, `timestamp`, `localtime`, `localdate`, `date.truncate`,
  `datetime.truncate`, `localdatetime.truncate` [temporal_functions.py:register]
- `math_functions.register`: `abs`, `ceil`, `floor`, `round`, `sign`,
  `sqrt`, `cbrt`, `log`, `exp`, `cot`, `haversin`, `hypot`, `fmod`, `log2`,
  `bitAnd`, `bitOr`, `bitXor`, `bitNot`, `bitShiftLeft`, `bitShiftRight`,
  `gcd`, `lcm` [math_functions.py:register]
- `conversion_functions.register`: `toString`, `toInteger`, `toFloat`,
  `toBoolean`, `toStringOrNull`, `toBooleanOrNull`, `toIntegerOrNull`,
  `toFloatOrNull` [conversion_functions.py:register]
- `utility_functions.register`: `coalesce`, `id`, `elementId`, `nullIf`,
  `isNaN`, `infinity`, `isInfinite`, `isFinite`, `randomUUID`, `exists`
  [utility_functions.py:register]
- `extended_string_functions.register`: `left`, `right`, `ltrim`, `rtrim`,
  `replace`, `split`, `join`, `reverse`, `length`, `isEmpty`, `lpad`,
  `rpad`, `repeat`, `btrim`, `indexOf`, `charAt`, `char`, `charCodeAt`,
  `normalize`, `startsWith`, `endsWith`, `contains`, `byteSize`
  [extended_string_functions.py:register]
- `list_functions.register`: `toList`, `head`, `last`, `tail`, `range`,
  `sin`/`cos`/`tan`/`asin`/`acos`/`atan`, `atan2`, `sinh`/`cosh`/`tanh`,
  `degrees`, `radians`, `pi`, `e`, `rand`, `log10`, `pow`, `sort`,
  `flatten`, `toStringList`, `toIntegerList`, `toFloatList`,
  `toBooleanList`, `min`, `max` [list_functions.py:register]
- `register_user_function`: public entry point wrapping a plain scalar
  Python callable and registering it on `ScalarFunctionRegistry.get_instance()`
  [user_functions.py:register_user_function]

## Invariants
- Registry is a singleton created only via `get_instance()`, which triggers
  a one-time `_register_builtin_functions()` call [__init__.py:get_instance]
- `execute()` validates arg count against `min_args`/`max_args`, raising
  `FunctionArgumentError` outside range, and requires the underlying
  callable return a `pd.Series`, else raises `WrongCypherTypeError`
  [__init__.py:execute]
- Function names are stored/looked up lowercase for case-insensitive Cypher
  matching [__init__.py:register_function]
- `isInteger`/`isFloat`/`isBoolean` check `bool` before `int` because `bool`
  is a subclass of `int` in Python [__init__.py:_register_type_predicate_functions]
- `lpad`/`rpad`/`repeat` enforce `MAX_COLLECTION_SIZE` and raise
  `SecurityError` if the requested size/count exceeds it
  [extended_string_functions.py:_lpad]
- `range()` estimates output size before materializing and raises
  `SecurityError` if it would exceed `MAX_COLLECTION_SIZE`
  [list_functions.py:_range]
- `contains()`/`startsWith()`/`endsWith()` always use literal (`regex=False`)
  matching [extended_string_functions.py:_str_predicate]
- `sort()` places null elements at the end in ascending order
  [list_functions.py:_sort]
- `_to_integer` truncates toward zero (via `np.fix`) rather than rounding,
  matching Cypher `toInteger` semantics [conversion_functions.py:_to_integer]
- `_coalesce` raises `FunctionArgumentError` if called with zero series
  arguments [utility_functions.py:_coalesce]
- `register_user_function` raises `TypeError` if the function's inferred
  `max_args` is 0 (i.e. the function takes no positional arguments)
  [user_functions.py:register_user_function]
- `_wrap_row_wise` raises `TypeError` if called with zero positional Series
  arguments; any row with a null input is short-circuited to `None` without
  invoking `func` [user_functions.py:_wrap_row_wise]

## Side Effects
- `register_function` logs `LOGGER.warning` on overwriting an
  already-registered function name and `LOGGER.debug` on every
  registration [__init__.py:register_function]
- `_register_hash_encoding_functions` performs MD5/SHA1/SHA256 digest
  computation and base64 encode/decode (CPU-bound, no network/disk)
  [__init__.py:_register_hash_encoding_functions]
- `_rand` draws from `secrets.SystemRandom`, consuming OS entropy
  [list_functions.py:_rand]
- `_timestamp` reads the system clock via `time.time()`; `_datetime`/
  `_date`/`_localtime`/`_localdate` read the system clock via
  `datetime.now()`/`date.today()` for zero-arg invocations
  [temporal_functions.py:_timestamp]
- `_random_uuid` generates fresh UUIDs via `uuid.uuid4()`, consuming OS
  entropy [utility_functions.py:_random_uuid]
- `_wrap_row_wise` emits `WARNING`-level log lines via `shared.logger.LOGGER`
  on per-row function failures and a summary count at the end
  [user_functions.py:_wrap_row_wise]
- Mutates module-level singleton state (`_instance`, `self._functions` dict)
  on first `get_instance()` call [__init__.py:ScalarFunctionRegistry]

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
