# php-base

Обёртка над расширением PHP **mysqli** для работы с MySQL / MariaDB.

- PHP >= 7.4, mysqli + mysqlnd
- Подключение к базе **ленивое**: `connect()` только сохраняет параметры, а реальное соединение устанавливается при первом обращении к базе.
- Все значения в запросах передаются через подготовленные выражения (`prepare` / `execute`), типы (`i`, `s`, `d`, `b`) определяются автоматически.
- Есть кэширование информации о структуре таблиц и первичных ключей.

## Установка

```bash
composer require fmihel/php-base
```

## Содержание

- [Быстрый старт](#быстрый-старт)
- [Класс Base](#класс-base)
  - [Подключение / отключение](#подключение--отключение)
  - [Кодировка](#кодировка)
  - [Низкоуровневые запросы](#низкоуровневые-запросы)
  - [Высокоуровневые выборки](#высокоуровневые-выборки)
  - [Подготовленные запросы](#подготовленные-запросы)
  - [Транзакции](#транзакции)
  - [Структура таблиц](#структура-таблиц)
  - [Кэш](#кэш)
- [Класс Table](#класс-table)
  - [update](#update)
  - [insert](#insert)
  - [insertOrUpdate](#insertorupdate)
  - [getPrimary](#getprimary)
  - [uuid](#uuid)
  - [Функциональные значения (EXPRESSION)](#функциональные-значения-expression)
- [Обработка ошибок](#обработка-ошибок)

---

## Быстрый старт

```php
use fmihel\base\Base;

require_once __DIR__ . '/vendor/autoload.php';

// сохранение параметров подключения (реального соединения ещё нет)
Base::connect('localhost', 'user', 'pass', 'database', 'alias');

// первый запрос установит соединение автоматически
$rows = Base::rows('select * from `users`', 'alias');
```

Параметры подключения передаются в [`Base::connect()`](source/Base.php:53):

| Параметр   | Описание                                        |
|------------|-------------------------------------------------|
| `$server`  | хост сервера БД                                 |
| `$user`    | пользователь                                    |
| `$pass`    | пароль                                          |
| `$baseName`| имя базы данных                                 |
| `$alias`   | алиас соединения (используется во всех методах) |
| `$default` | массив значений по умолчанию (необязательно)    |

Во всех методах вторым параметром передаётся **алиас соединения**, что позволяет работать одновременно с несколькими базами.

---

## Класс Base

Класс [`Base`](source/Base.php:23) — низкоуровневая обёртка над `mysqli`.

### Подключение / отключение

```php
// сохранить параметры подключения
Base::connect($server, $user, $pass, $baseName, $alias);

// признак того, что соединение установлено
Base::connected($alias); // bool

// закрыть соединение и сбросить кэш
Base::disconnect($alias);
```

Реальное соединение открывается автоматически (метод `connection()`) внутри первого метода, требующего работу с базой. Если соединение невозможно — выбрасывается исключение [`BaseNotConnect`](source/exceptions/BaseNotConnect.php).

### Кодировка

```php
// получить текущую кодировку
$coding = Base::charSet($alias);

// установить кодировку
Base::charSet($alias, 'utf8mb4');

// в момент запроса можно временно переопределить кодировку через param['coding']
Base::rows('select * from `users`', $alias, ['coding' => 'cp1251']);
```

При установке кодировки соединение приводится к заданной, а предыдущая восстанавливается после выполнения операции. Значение по умолчанию — `utf8` (см. [`Base::$default`](source/Base.php:31)).

### Низкоуровневые запросы

```php
// выполнить простой запрос без шаблонов
$result = Base::query('update `users` set `AGE` = 30 where `ID_USER` = 1', $alias);
// для выборок вернёт mysqli_result, для модифицирующих — true

// получить DataSet и перебрать строки
$ds = Base::ds('select * from `users`', $alias);
while (($row = Base::read($ds)) !== null) {
    // $row — ассоциативный массив
}

// переместить указатель на первую строку
Base::first($ds);
```

- [`Base::query()`](source/Base.php:131) — простой запрос без шаблонов.
- [`Base::ds()`](source/Base.php:153) — возвращает DataSet (`mysqli_result`).
- [`Base::read()`](source/Base.php:159) — читает строку из DataSet или `null` в конце.
- [`Base::first()`](source/Base.php:169) — сбрасывает указатель на первую строку.

### Высокоуровневые выборки

Все методы принимают параметр `$param`, управляющий поведением:

| Ключ       | Описание                                                                 |
|------------|--------------------------------------------------------------------------|
| `default`  | значение, возвращаемое при пустом/ошибочном результате                    |
| `field`    | имя поля, значение которого вернёт `value()` (иначе — первое поле)       |
| `filter`   | функция обработки каждой строки (для `rows()`)                           |
| `coding`   | временная кодировка соединения                                           |

Если `default` не задан или равен [`Base::EXCEPTION`](source/Base.php:27) (значение `'-exception-'`), при пустом/ошибочном результате выбрасывается [`BaseException`](source/exceptions/BaseException.php).

```php
// значение первого поля (или поля из param['field'])
$age = Base::value('select `AGE` from `users` where `ID_USER` = 1', $alias);

// первая строка запроса
$row = Base::row('select * from `users` where `ID_USER` = 1', $alias);

// набор строк
$rows = Base::rows('select * from `users`', $alias);

// с обработкой значений через filter
$rows = Base::rows('select * from `users`', $alias, [
    'filter' => function ($row) {
        $row['AGE'] = (int) $row['AGE'];
        return $row; // вернуть null, чтобы исключить строку из результата
    },
]);

// результат по умолчанию вместо исключения
$row = Base::row('select * from `users` where `ID_USER` = 999', $alias, ['default' => []]);
```

- [`Base::value()`](source/Base.php:188) — значение одного поля.
- [`Base::row()`](source/Base.php:221) — первая строка.
- [`Base::rows()`](source/Base.php:255) — набор строк. Для `rows()` значением по умолчанию является `[]`.

### Подготовленные запросы

Два стиля плейсхолдеров (смешивать в одном запросе нельзя):

```php
// 1) именованный стиль
$stmt = Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?ID_USER', $alias);
Base::execute($stmt, ['NAME' => 'Mike', 'ID_USER' => 1]);
Base::execute($stmt, ['NAME' => 'Soma', 'ID_USER' => 2]); // запрос переиспользуется
$stmt->close();

// 2) позиционный стиль
$stmt = Base::prepare('insert into `users` (`NAME`,`AGE`) values (?,?)', $alias);
Base::execute($stmt, ['Mike', 30]);
$stmt->close();
```

- [`Base::prepare()`](source/Base.php:387) — подготавливает запрос и возвращает объект [`PreparedStatement`](source/PreparedStatement.php:20). Тип и порядок имён фиксируются на этапе подготовки.
- [`Base::execute()`](source/Base.php:417) — привязывает значения и выполняет запрос. Для выборок возвращает `mysqli_result`, иначе `true`. Типы (`i`, `s`, `d`, `b`) определяются автоматически.

Один подготовленный запрос можно выполнять многократно с разными данными — это эффективно и защищает от SQL-инъекций.

### Транзакции

```php
Base::startTransaction($alias);
try {
    Base::query('update `users` set `AGE` = 30 where `ID_USER` = 1', $alias);
    Base::commit($alias);
} catch (\Exception $e) {
    Base::rollback($alias);
}
```

- [`Base::startTransaction()`](source/Base.php:302) — открывает транзакцию.
- [`Base::commit()`](source/Base.php:322) — подтверждает транзакцию.
- [`Base::rollback()`](source/Base.php:345) — откатывает транзакцию.

Транзакции поддерживают **вложенность** через внутренний счётчик: реальный `START TRANSACTION` выполняется только при первом входе, а `COMMIT` — при обнулении счётчика.

### Структура таблиц

```php
// список имён полей: ['ID_USER', 'NAME', 'AGE', ...]
Base::fieldsInfo('users', $alias);

// хеш [ИмяПоля => Тип]: ['ID_USER' => 'int(11)', ...]
Base::fieldsInfo('users', $alias, 'types');

// полные строки SHOW COLUMNS
Base::fieldsInfo('users', $alias, 'full');

// хеш [ИмяПоля => код prepare]: ['NAME' => 's', 'AGE' => 'i', ...]
Base::fieldsInfo('users', $alias, 'prepare');

// принудительно перечитать из базы, минуя кэш
Base::fieldsInfo('users', $alias, 'short', true);
```

[`Base::fieldsInfo()`](source/Base.php:458) возвращает форму результата по `$infoType`:

| `$infoType` | Результат                                                     |
|-------------|---------------------------------------------------------------|
| `short`     | список имён полей (по умолчанию)                              |
| `types`     | хеш `[ИмяПоля => Тип]`                                        |
| `full`      | массив строк, как их вернул `SHOW COLUMNS`                    |
| `prepare`   | хеш `[ИмяПоля => код prepare]`                                |

Данные кэшируются на уровне соединения; кэш сбрасывается при `disconnect()`.

### Кэш

Статический класс [`Cache`](source/Cache.php:9) используется для кэширования структуры таблиц и первичных ключей.

```php
Cache::cache(['key'], fn() => ...);   // получить/вычислить значение
Cache::update(['key'], $data);  // обновить значение
Cache::free();                  // очистить весь кэш
```

---

## Класс Table

Класс [`Table`](source/Table.php:8) — высокоуровневые операции над таблицами. Использует `Base` под капотом, автоматически фильтрует данные по существующим полям и исключает первичный ключ из обновления/вставки там, где это необходимо.

Свойства настройки UUID:

```php
Table::$lengthUUID = 32;  // длина генерируемого кода
Table::$nameUUID   = 'UUID';
```

### update

[`Table::update()`](source/Table.php:16) — обновление записей таблицы.

```php
Table::update([
    'table'   => 'users',
    'data'    => ['NAME' => 'RENAME', 'ID_USER' => 1],
    'where'   => 'ID_USER=?ID_USER',
    'alias'   => 'test',
    'execute' => true,
]);
```

| Ключ       | Описание                                                  |
|------------|-----------------------------------------------------------|
| `table`    | имя таблицы                                               |
| `data`     | данные (именованный список)                               |
| `where`    | условие **обязательно** (иначе `BaseException`)           |
| `alias`    | алиас соединения                                          |
| `coding`   | кодировка                                                 |
| `exclude`  | список исключаемых имён из `data`                         |
| `include`  | список включаемых имён из `data`                          |
| `log`      | если `true` — вывести в лог получившийся запрос           |
| `execute`  | если `true` (по умолчанию) — выполнить запрос             |

Первичный ключ таблицы автоматически добавляется в `exclude`.

### insert

[`Table::insert()`](source/Table.php:84) — вставка записи. Возвращает `insert_id` или `-1`.

```php
$id = Table::insert([
    'table' => 'users',
    'data'  => ['NAME' => 'INSERTED', 'AGE' => 333],
    'alias' => 'test',
]);
```

Параметры аналогичны `update()` (кроме `where`, который здесь не требуется). Первичный ключ автоматически исключается из вставляемых данных.

### insertOrUpdate

[`Table::insertOrUpdate()`](source/Table.php:153) — выполняет `INSERT ... ON DUPLICATE KEY UPDATE`. Если запись с таким ключом существует — обновит, иначе создаст. Возвращает `insert_id` или `-1`.

```php
$id = Table::insertOrUpdate([
    'table' => 'users',
    'data'  => ['NAME' => 'MODIF', 'ID_USER' => 2],
    'alias' => 'test',
]);
```

Поля, кроме первичного ключа, попадают в секцию `UPDATE`.

### getPrimary

[`Table::getPrimary()`](source/Table.php:229) — возвращает имя первичного ключа таблицы (или пустую строку, если его нет). Результат кэшируется.

```php
$pk = Table::getPrimary('users', 'test'); // 'ID_USER'
```

### uuid

[`Table::uuid()`](source/Table.php:259) — генерирует UUID (версия 4). По умолчанию возвращает 32-символьный код без дефисов; если `$count >= 36` — стандартный UUID с дефисами.

```php
$uuid = Table::uuid();      // 32 символа
$uuid = Table::uuid(8);     // 8 символов
$uuid = Table::uuid(36);    // стандартный UUID: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
```

### Функциональные значения (EXPRESSION)

Любое значение в `data` можно обернуть в глобальную функцию `EXPRESSION()`, чтобы оно попало в результирующий SQL **как есть**, без параметризации (плейсхолдера). Это удобно для SQL-выражений: функций (`CURRENT_TIMESTAMP`, `NOW()`), вычислений по столбцу (`AGE = AGE + 1`) и т.п.

Функции `EXPRESSION()`, `IS_EXPRESSION()`, `UN_EXPRESSION()` объявлены глобально (подключаются автоматически через Composer), вызывать их можно без namespace.

```php
use fmihel\base\Table;

// обновление: `LAST_MODIFY` подставится как выражение
Table::update([
    'table' => 'users',
    'data'  => ['LAST_MODIFY' => EXPRESSION('CURRENT_TIMESTAMP'), 'ID_USER' => 1],
    'where' => '`ID_USER` = ?ID_USER',
    'alias' => 'test',
]);
// update `users` set `LAST_MODIFY`=CURRENT_TIMESTAMP where `ID_USER` = 1

// выражение может ссылаться на столбец таблицы
Table::update([
    'table' => 'users',
    'data'  => ['AGE' => EXPRESSION('`AGE` + 1')],
    'where' => '`ID_USER` = 1',
    'alias' => 'test',
]);
// update `users` set `AGE`=`AGE` + 1 where `ID_USER` = 1
```

Поддерживается во всех методах записи: [`update()`](#update), [`insert()`](#insert) и [`insertOrUpdate()`](#insertorupdate) (для `insert` / `insertOrUpdate` выражение в `VALUES` вычисляется в контексте вставляемой строки, поэтому ссылки на другие столбцы этой строки недоступны — используйте функции и литералы).

Обычные значения (не обёрнутые в `EXPRESSION()`) по-прежнему передаются через подготовленные выражения с автоматическим определением типа.

---

## Обработка ошибок

Исключения находятся в пространстве имён [`fmihel\base\exceptions`](source/exceptions):

| Исключение                                                       | Когда выбрасывается                                            |
|------------------------------------------------------------------|----------------------------------------------------------------|
| [`BaseException`](source/exceptions/BaseException.php)           | ошибка SQL, пустой результат при `default = Base::EXCEPTION`   |
| [`BaseNotConnect`](source/exceptions/BaseNotConnect.php)         | не удалось подключиться к базе                                 |
| [`MethodIsNotDefined`](source/exceptions/MethodIsNotDefined.php) | вызов неопределённого метода                                   |
| [`ParamNotDefined`](source/exceptions/ParamNotDefined.php)       | не задан обязательный параметр                                 |

Значение по умолчанию [`Base::EXCEPTION`](source/Base.php:27) (`'-exception-'`) используется как маркер: если для выборки не задан `default` (или он равен этому маркеру), при пустом/ошибочном результате выбрасывается `BaseException`. Чтобы вместо исключения получить значение по умолчанию — передайте `['default' => ...]`.

## Тесты

```bash
composer test        # phpunit
composer testdox     # phpunit --testdox
```

## Лицензия

MIT.
