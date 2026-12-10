<?php

namespace fmihel\base;

class Validate
{
    /** возвращает $fieldValues только по действительно сущесвующим в таблице полям */
    public static function keys(array $FieldValues, string $table, string $alias): array
    {
        $fields = Base::fieldsInfo($table, $alias, 'short');
        $out    = [];
        foreach ($FieldValues as $key => $val) {
            if (array_search($key, $fields) !== false) {
                $out[$key] = $val;
            }
        }
        return $out;

    }

}
