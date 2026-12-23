# php-base

Обёртка над расширением PHP **mysqli** для работы с MySQL / MariaDB.

- PHP >= 7.4, mysqli + mysqlnd
- Подключение к базе **ленивое**: `connect()` только сохраняет параметры, а реальное соединение устанавливается при первом обращении к базе.
- Все значения в запросах передаются через подготовленные выражения (`prepare` / `execute`), типы (`i`, `s`, `d`, `b`) определяются автоматически.
- Есть кэширование информации о структуре таблиц и первичных ключей.

## 1. Установка

```bash
composer require fmihel/php-base
```

## 2. Быстрый старт

```php
use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ConnectError;

require_once __DIR__ . '/vendor/autoload.php';

// сохранение параметров подключения (реального соединения ещё нет)
Base::connect([
    'server'   => 'localhost',
    'baseName' => 'test',
    'user'     => 'test',
    'pass'     => 'test',
    'alias'    => 'test',
]);

try {
    // первый запрос установит соединение автоматически
    $rows = Base::rows('select * from `users`', 'test');
} catch (ConnectError $e) {
    // не удалось подключиться к базе
} catch (BaseException $e) {
    // ошибка SQL 
}
```

Параметры подключения передаются единым массивом в [`Base::connect()`](source/Base.php:40):

| Ключ       | Описание                                                       |
|------------|----------------------------------------------------------------|
| `server`   | хост сервера БД                                                |
| `user`     | пользователь                                                   |
| `pass`     | пароль                                                         |
| `baseName` | имя базы данных                                                |
| `alias`    | алиас соединения (используется во всех методах)                |
| `charset`  | кодировка соединения (алиас ключа `coding`, по умолчанию `utf8`) |
| `port`     | порт (необязательно)                                           |
| `socket`   | unix-socket (необязательно)                                    |
| `default`  | массив значений по умолчанию для методов (необязательно)       |

Во всех методах вторым параметром передаётся **алиас соединения**, что позволяет работать одновременно с несколькими базами.

## 3. Класс Base

Класс [`Base`](source/Base.php:23) — низкоуровневая обёртка над `mysqli`.

### Публичные методы

| Имя функции | Параметры | Результат и описание |
|-------------|-----------|----------------------|
|Функции соединения|||
| [`connect()`](source/Base.php:40) | `array $config` — параметры подключения[ `server`=>string, `user`=>string, `pass`=>string, `baseName`=>string, `alias`=>string, `charset`/`coding`=>string, `port`=>int, `socket`=>int, `default`=>array ] | `void`. Сохраняет параметры подключения по алиасу (реального соединения ещё нет). |
| [`disconnect()`](source/Base.php:63) | `string $alias` — алиас соединения | `void`. Закрывает соединение по алиасу и сбрасывает кэш. |
| [`is_connected()`](source/Base.php:86) | `string $alias` — алиас соединения | `bool`. Признак того, что соединение установлено. |
| [`charSet()`](source/Base.php:170) | `string $alias` — алиас;<br> `$coding = null` — кодировка (если `null` — только чтение) | `string`. Без `$coding` — возвращает текущую кодировку; с `$coding` — устанавливает её. |
|Низкоуровневые запросы|||
| [`query()`](source/Base.php:201) | `string $sql` — SQL-запрос;<br> `string $alias` — алиас;<br> `array $param = []` — параметры (в т.ч. `coding`) | `mysqli_result\|bool`. Простой запрос без шаблонов: `mysqli_result` для выборок, `true` для модифицирующих. |
| [`ds()`](source/Base.php:216) | `string $sql` — SQL-запрос; `string $alias` — алиас; `array $param = []` — параметры | `mysqli_result`. DataSet для перебора строк через `read()`. |
| [`read()`](source/Base.php:222) | `$ds` — DataSet (`mysqli_result`) | `array\|null`. Очередная строка (асс. массив) или `null` в конце. |
| [`free()`](source/Base.php:237) | `$ds` — DataSet (`mysqli_result`) | `void`. Освобождает ресурс результата. |
| [`first()`](source/Base.php:251) | `$ds` — DataSet (`mysqli_result`) | `mixed`. Перемещает указатель на первую строку, возвращает сам `$ds`. |
|Высокоуровневые выборки|||
| [`value()`](source/Base.php:277) | `string $sql` — SQL-запрос;<br> `string $alias` — алиас;<br> `array $param = []` — параметры (`default`, `field`, `coding`) | `mixed`. Значение первого поля (или поля `$param['field']`); при пустом/ошибочном результате — `$param['default']`. |
| [`row()`](source/Base.php:315) | `string $sql` — SQL-запрос;<br> `string $alias` — алиас;<br> `array $param = []` — параметры | `array`. Первая строка запроса или `[]`. |
| [`rows()`](source/Base.php:342) | `string $sql` — SQL-запрос;<br> `string $alias` — алиас;<br> `array $param = []` — параметры (в т.ч. `filter`) | `array`. Набор строк; поддерживает фильтрацию через `$param['filter']`. |
|Транзакции|||
| [`startTransaction()`](source/Base.php:386) | `string $alias` — алиас соединения | `void`. Открывает транзакцию (поддерживает вложенность через счётчик). |
| [`commit()`](source/Base.php:406) | `string $alias` — алиас соединения | `void`. Подтверждает транзакцию (COMMIT при обнулении счётчика). |
| [`rollback()`](source/Base.php:428) | `string $alias` — алиас соединения | `void`. Откатывает транзакцию (ROLLBACK при обнулении счётчика). |
|Подготовленные запросы|||
| [`prepare()`](source/Base.php:472) | `string $template` — шаблон запроса;<br> `string $alias` — алиас соединения | [`PreparedStatement`](source/PreparedStatement.php:20). Подготавливает запрос; стиль и порядок плейсхолдеров фиксируются здесь. |
| [`execute()`](source/Base.php:496) | `$stmt` — [`PreparedStatement`](source/PreparedStatement.php:20);<br> `array $FieldValues` — значения для привязки | `mysqli_result\|bool`. Привязывает значения и выполняет подготовленный запрос. |
|утилиты|||
| [`fieldsInfo()`](source/Base.php:538) | `string $table` — имя таблицы;<br> `string $alias` — алиас;<br> `string $infoType = 'short'` — форма результата;<br> `bool $refresh = false` — перечитать минуя кэш | `array`. Информация о полях таблицы в форме `$infoType`. |

### Публичные константы и свойства

| Имя | Значение / тип | Описание |
|-----|----------------|----------|
| [`Base::EXCEPTION`](source/Base.php:25) | `'-exception-'` | Маркер: при пустом/ошибочном результате выбросить `BaseException`. |
| [`Base::UNDEFINED`](source/Base.php:26) | `'-undefined-'` | Маркер «значение не задано». |
| [`Base::$default`](source/Base.php:29) | `array` | Общие значения по умолчанию для всех соединений (`coding`, `default`). |
| [`Base::$connections`](source/Base.php:35) | `array` | Хранилище параметров и состояния соединений по алиасам. |

### Параметр `$param` методов выборки

| Ключ      | Описание                                                                |
|-----------|-------------------------------------------------------------------------|
| `default` | значение, возвращаемое при пустом/ошибочном результате                  |
| `field`   | имя поля, значение которого вернёт `value()` (иначе — первое поле)      |
| `filter`  | функция обработки каждой строки (`rows()`); вернув `null`, можно исключить строку |
| `coding`  | временная кодировка соединения                                          |

Если `default` не задан, при пустом/ошибочном результате выбрасывается [`BaseException`](source/exceptions/BaseException.php). Чтобы вместо исключения получить значение — передайте `['default' => ...]`.

### `fieldsInfo()` — форма результата

| `$infoType` | Результат                          |
|-------------|------------------------------------|
| `short`     | список имён полей (по умолчанию)   |
| `types`     | хеш `[ИмяПоля => Тип]`             |
| `full`      | массив строк, как их вернул `SHOW COLUMNS` (включая `prepare`) |
| `prepare`   | хеш `[ИмяПоля => код prepare]`     |

Данные кэшируются на уровне соединения; кэш сбрасывается при `disconnect()`.

### Функциональные значения (EXPRESSION)

Любое значение в `data` методов `Table` можно обернуть в глобальную функцию `EXPRESSION()`, чтобы оно попало в SQL **как есть**, без параметризации (для `CURRENT_TIMESTAMP`, `NOW()`, `AGE = AGE + 1` и т.п.). Функции [`EXPRESSION()`](source/utils/EXPRESSION.php:28), [`UN_EXPRESSION()`](source/utils/EXPRESSION.php:34) и [`IS_EXPRESSION()`](source/utils/EXPRESSION.php:43) объявлены глобально и подключаются через Composer.

## 4. Класс Table

Класс [`Table`](source/Table.php:13) — высокоуровневые операции над таблицами. Использует `Base` под капотом, автоматически фильтрует данные по существующим полям и исключает первичный ключ там, где это необходимо.

Свойства настройки UUID:

```php
Table::$lengthUUID = 32;  // длина генерируемого кода
Table::$nameUUID   = 'UUID';
```

### Публичные методы

#### Запись данных

| Имя функции | Параметры | Результат и описание |
|-------------|-----------|----------------------|
| [`update()`](source/Table.php:20) | `array $param`=[`table`, `data`, `where` (обязателен), `alias`, `coding`, `exclude`, `include`, `log`, `execute`] | `void`. Обновляет записи таблицы. Первичный ключ автоматически исключается из `data`. |
| [`insert()`](source/Table.php:62) | `array $param`=[`table`, `data`, `alias`, `coding`, `exclude`, `include`, `log`, `execute`] | `int`. Вставляет запись и возвращает `insert_id` или `-1`. Первичный ключ автоматически исключается. |
| [`insertOrUpdate()`](source/Table.php:104) | `array $param`=[`table`, `data`, `alias`, `coding`, `exclude`, `include`, `log`, `execute`]  | `int`. `INSERT ... ON DUPLICATE KEY UPDATE`: обновит существующую запись или создаст новую. Возвращает `insert_id` или `-1`. |
| [`delete()`](source/Table.php:147) | `array $param`=[`table`, `where` (обязателен), `alias`, `log`, `execute`] | `void`. Удаляет записи по `where`. |

#### Структура и утилиты

| Имя функции | Параметры | Результат и описание |
|-------------|-----------|----------------------|
| [`getPrimary()`](source/Table.php:177) | `string $table` — имя таблицы;<br> `string $alias` — алиас соединения | `string`. Имя первичного ключа таблицы (пустая строка, если ключа нет). Результат кэшируется. |
| [`uuid()`](source/Table.php:370) | `int $count = -1` — длина кода (по умолчанию `$lengthUUID`) | `string`. Генерирует UUID (v4): при `$count < 36` — компактный код без дефисов, при `$count >= 36` — стандартный UUID с дефисами. |

### Параметры `$param` методов записи

| Ключ      | Описание                                                          |
|-----------|-------------------------------------------------------------------|
| `table`   | имя таблицы                                                       |
| `data`    | данные (именованный список `[Поле => Значение]`)                  |
| `where`   | условие (`update`, `delete` — обязательно, иначе `BaseException`) |
| `alias`   | алиас соединения                                                  |
| `coding`  | кодировка                                                         |
| `exclude` | список исключаемых имён из `data`                                 |
| `include` | список включаемых имён из `data`                                  |
| `log`     | если `true` — вывести в лог получившийся запрос                   |
| `execute` | если `true` (по умолчанию) — выполнить запрос                     |

### Примеры

```php
use fmihel\base\Table;

// update
Table::update([
    'table' => 'users',
    'data'  => ['NAME' => 'RENAME', 'ID_USER' => 1],
    'where' => '`ID_USER` = ?ID_USER',
    'alias' => 'test',
]);

// insert
$id = Table::insert([
    'table' => 'users',
    'data'  => ['NAME' => 'INSERTED', 'AGE' => 333],
    'alias' => 'test',
]);

// insertOrUpdate
$id = Table::insertOrUpdate([
    'table' => 'users',
    'data'  => ['NAME' => 'MODIF', 'ID_USER' => 2],
    'alias' => 'test',
]);

// delete
Table::delete([
    'table' => 'users',
    'where' => '`ID_USER` = 2 or `ID_USER` = 3',
    'alias' => 'test',
]);

// функциональное значение (подставляется в SQL как есть)
Table::update([
    'table' => 'users',
    'data'  => ['LAST_MODIFY' => EXPRESSION('CURRENT_TIMESTAMP'), 'ID_USER' => 1],
    'where' => '`ID_USER` = ?ID_USER',
    'alias' => 'test',
]);
// update `users` set `LAST_MODIFY`=CURRENT_TIMESTAMP where `ID_USER` = 1
```

## 5. Обработка ошибок

Исключения находятся в пространстве имён [`fmihel\base\exceptions`](source/exceptions).

| Имя класса | Описание |
|------------|----------|
| [`BaseException`](source/exceptions/BaseException.php) | Базовое исключение библиотеки (наследник `\Exception`): ошибка SQL, пустой результат и другие ошибки уровня `Base`/`Table`. |
| [`ConnectError`](source/exceptions/ConnectError.php) | Не удалось подключиться к базе (наследник `BaseException`). |
| [`TransactionError`](source/exceptions/TransactionError.php) | Ошибка управления транзакцией: сбой `startTransaction` / `commit` / `rollback` (наследник `BaseException`). |
| [`MethodIsNotDefined`](source/exceptions/MethodIsNotDefined.php) | Вызов неопределённого метода (наследник `BaseException`). |
| [`ParamNotDefined`](source/exceptions/ParamNotDefined.php) | Не задан обязательный параметр (наследник `BaseException`). |

Все исключения наследуются от [`BaseException`](source/exceptions/BaseException.php), поэтому достаточно перехватить `BaseException`, чтобы поймать любую ошибку библиотеки (а `ConnectError` — при необходимости отдельно).

Значение [`Base::EXCEPTION`](source/Base.php:25) (`'-exception-'`) используется как маркер: если для выборки не задан `default` (или он равен этому маркеру), при пустом/ошибочном результате выбрасывается `BaseException`. Чтобы вместо исключения получить значение по умолчанию — передайте `['default' => ...]`.

## Тесты

```bash
composer test        # phpunit
composer testdox     # phpunit --testdox
```

## Лицензия

MIT.
