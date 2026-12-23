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
    // ошибка SQL / пустой результат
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

| Имя и интерфейс | Возвращаемый результат | Описание |
|-----------------|------------------------|----------|
| [`connect(array $config)`](source/Base.php:40) | `void` | Сохраняет параметры подключения по алиасу (реального соединения ещё нет). |
| [`disconnect(string $alias)`](source/Base.php:63) | `void` | Закрывает соединение по алиасу и сбрасывает кэш. |
| [`is_connected(string $alias): bool`](source/Base.php:86) | `bool` | Признак того, что соединение установлено. |
| [`option(string $key, array $param, string $alias)`](source/Base.php:94) | `mixed` | Вычисляет значение параметра `$key`: из `$param`, затем из `default` соединения, затем из [`Base::$default`](source/Base.php:29). |
| [`charSet(string $alias, $coding = null): string`](source/Base.php:170) | `string` | Без `$coding` — возвращает текущую кодировку; с `$coding` — устанавливает её. |
| [`query(string $sql, string $alias, array $param = [])`](source/Base.php:201) | `mysqli_result\|bool` | Простой запрос без шаблонов: `mysqli_result` для выборок, `true` для модифицирующих. |
| [`ds(string $sql, string $alias, array $param = [])`](source/Base.php:216) | `mysqli_result` | Возвращает DataSet для перебора строк через `read()`. |
| [`read($ds)`](source/Base.php:222) | `array\|null` | Читает очередную строку DataSet (асс. массив) или `null` в конце. |
| [`free($ds)`](source/Base.php:237) | `void` | Освобождает ресурс результата. |
| [`first($ds)`](source/Base.php:251) | `mixed` | Перемещает указатель DataSet на первую строку, возвращает сам `$ds`. |
| [`value(string $sql, string $alias, array $param = [])`](source/Base.php:277) | `mixed` | Значение первого поля (или поля `$param['field']`); при пустом/ошибочном результате — `$param['default']`. |
| [`row(string $sql, string $alias, array $param = []): array`](source/Base.php:315) | `array` | Первая строка запроса или `[]`. |
| [`rows(string $sql, string $alias, array $param = []): array`](source/Base.php:342) | `array` | Набор строк; поддерживает `$param['filter']`. |
| [`startTransaction(string $alias)`](source/Base.php:386) | `void` | Открывает транзакцию (поддерживает вложенность через счётчик). |
| [`commit(string $alias)`](source/Base.php:406) | `void` | Подтверждает транзакцию (COMMIT при обнулении счётчика). |
| [`rollback(string $alias)`](source/Base.php:428) | `void` | Откатывает транзакцию (ROLLBACK при обнулении счётчика). |
| [`prepare(string $template, string $alias): PreparedStatement`](source/Base.php:472) | [`PreparedStatement`](source/PreparedStatement.php:20) | Подготавливает запрос; стиль и порядок плейсхолдеров фиксируются здесь. |
| [`execute($stmt, array $FieldValues)`](source/Base.php:496) | `mysqli_result\|bool` | Привязывает значения и выполняет подготовленный запрос. |
| [`fieldsInfo(string $table, string $alias, string $infoType = 'short', bool $refresh = false): array`](source/Base.php:538) | `array` | Информация о полях таблицы в форме `$infoType`. |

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

| Имя и интерфейс | Возвращаемый результат | Описание |
|-----------------|------------------------|----------|
| [`update(array $param)`](source/Table.php:20) | `void` | Обновляет записи таблицы. `where` обязателен. Первичный ключ автоматически исключается из `data`. |
| [`insert(array $param)`](source/Table.php:62) | `int` | Вставляет запись. Возвращает `insert_id` или `-1`. Первичный ключ автоматически исключается. |
| [`insertOrUpdate(array $param)`](source/Table.php:104) | `int` | `INSERT ... ON DUPLICATE KEY UPDATE`: обновит существующую запись или создаст новую. Возвращает `insert_id` или `-1`. |
| [`delete(array $param)`](source/Table.php:147) | `void` | Удаляет записи по `where` (обязателен). |
| [`getPrimary(string $table, string $alias): string`](source/Table.php:177) | `string` | Имя первичного ключа таблицы (пустая строка, если ключа нет). Результат кэшируется. |
| [`uuid(int $count = -1)`](source/Table.php:370) | `string` | Генерирует UUID (v4): при `$count < 36` — компактный код без дефисов, при `$count >= 36` — стандартный UUID с дефисами. |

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
