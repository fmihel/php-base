<?php

namespace fmihel\base\utils;

class Type
{
    public static function get($value)
    {
        $type = gettype($value);

        if (($type === 'array') && (self::is_assoc($value))) {
            $type = 'assoc';
        }

        return $type;
    }
    public static function is_numeric($val)
    {
        if (($val === true) || ($val === false)) {
            return false;
        }

        $val    = trim($val.'');
        $result = is_numeric($val);


        return $result;
    }

    public static function is_assoc($array)
    {
        if (gettype($array) !== 'array') {
            return false;
        }


        try {
            $result = !!(count(array_filter(array_keys($array), 'is_string')) > 0);
        } catch (\Exception $e) {
            $result = false;
        }
        return $result;
    }

}
