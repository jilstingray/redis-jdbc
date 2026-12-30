grammar RedisSql;

options { caseInsensitive = true; }

statement : ((explain='EXPLAIN' analyze='ANALYZE'?)? query | insertStmt | updateStmt | deleteStmt) ';'? EOF ;
query : 'SELECT' distinct='DISTINCT'? item (',' item)* 'FROM' source
        ('WHERE' filter=expr)?
        ('GROUP' 'BY' groups+=column (',' groups+=column)*)?
        ('HAVING' having=expr)?
        ('ORDER' 'BY' ordering (',' ordering)*)?
        ('LIMIT' first=atom (',' second=atom | 'OFFSET' skipRows=atom)?
         | 'OFFSET' skipRows=atom)? ;
item : (id '.')? '*' | expr ('AS'? alias=id)? ;
ordering : expr (direction=('ASC'|'DESC'))? ;
source : (catalog=id '.')? tableName=id ('AS'? alias=id)? ;
insertStmt : 'INSERT' 'INTO' source '(' column (',' column)* ')'
             'VALUES' '(' atom (',' atom)* ')' ;
updateStmt : 'UPDATE' source 'SET' column '=' atom 'WHERE' expr ;
deleteStmt : 'DELETE' 'FROM' source 'WHERE' expr ;

expr : conjunction ('OR' conjunction)* ;
conjunction : predicate ('AND' predicate)* ;
predicate : sumExpr (
    comparison=('='|'!='|'<>'|'>'|'<'|'>='|'<=') sumExpr
    | neg='NOT'? kind='BETWEEN' sumExpr 'AND' sumExpr
    | neg='NOT'? kind='LIKE' sumExpr
    | neg='NOT'? kind='IN' '(' sumExpr (',' sumExpr)* ')'
    | kind='IS' neg='NOT'? 'NULL'
    )? ;
sumExpr : term (('+'|'-') term)* ;
term : primary (('*'|'/'|'%') primary)* ;
primary : atom | column | '(' expr ')' | id '(' ('*' | expr (',' expr)*) ')'
        | 'CASE' ('WHEN' expr 'THEN' expr)+ ('ELSE' fallback=expr)? 'END' ;
column : (qualifier=id '.')? name=id ;
atom : STRING | sign=('+'|'-')? NUMBER | '?' | 'NULL' ;
id : IDENT | QUOTED | 'ANALYZE' ;
IDENT : [a-z_] [a-z0-9_$]* ;
QUOTED : '"' ('""'|~'"')+ '"' | '`' ('``'|~'`')+ '`' ;
STRING : '\'' ('\'\'' | ~'\'')* '\'' ;
NUMBER : [0-9]+ ('.' [0-9]+)? ('E' [+-]? [0-9]+)? ;
WS : [ \n\r\t]+ -> skip ;
LINE : '--' ~[\r\n]* -> skip ;
BLOCK : '/*' .*? '*/' -> skip ;
