<?php
namespace fmihel\base\exceptions;

class BaseNotConnect extends \Exception
{
    public function __construct(string $alias)
    {
        parent::__construct("error connect to $alias");
    }
}
