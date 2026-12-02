<?php
namespace fmihel\base\exceptions;

class ParamNotDefined extends \Exception
{
    public function __construct(string $param)
    {
        parent::__construct("param $param not defined");
    }
}
