use lume_application::SqlFrontend;
use lume_core::*;
use std::collections::BTreeMap;
mod interval;

#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Word(String),
    Quoted(String),
    String(String),
    Number(String),
    Symbol(String),
    End,
}
#[derive(Clone, Debug)]
struct Token {
    kind: Kind,
    span: Span,
}
fn lex(sql: &str) -> Result<Vec<Token>> {
    let chars = sql.char_indices().collect::<Vec<_>>();
    let mut i = 0;
    let mut line = 1;
    let mut column = 1;
    let mut out = vec![];
    while i < chars.len() {
        let (offset, c) = chars[i];
        let span = Span {
            offset,
            line,
            column,
        };
        if c.is_whitespace() {
            if c == '\n' {
                line += 1;
                column = 1;
            } else {
                column += 1;
            }
            i += 1;
            continue;
        }
        if c == '-' && chars.get(i + 1).is_some_and(|x| x.1 == '-') {
            while i < chars.len() && chars[i].1 != '\n' {
                i += 1;
                column += 1;
            }
            continue;
        }
        if c == '/' && chars.get(i + 1).is_some_and(|x| x.1 == '*') {
            i += 2;
            column += 2;
            let mut depth = 1;
            while i < chars.len() && depth > 0 {
                if chars[i].1 == '/' && chars.get(i + 1).is_some_and(|x| x.1 == '*') {
                    depth += 1;
                    i += 2;
                    column += 2;
                } else if chars[i].1 == '*' && chars.get(i + 1).is_some_and(|x| x.1 == '/') {
                    depth -= 1;
                    i += 2;
                    column += 2;
                } else {
                    if chars[i].1 == '\n' {
                        line += 1;
                        column = 1;
                    } else {
                        column += 1;
                    }
                    i += 1;
                }
            }
            if depth != 0 {
                return Err(Error::new(ErrorCode::Syntax, "unterminated block comment").at(span));
            }
            continue;
        }
        let kind = if matches!(c, '\'' | '`' | '"') {
            let quote = c;
            let mut value = String::new();
            i += 1;
            column += 1;
            let mut closed = false;
            while i < chars.len() {
                let v = chars[i].1;
                if v == quote {
                    if chars.get(i + 1).is_some_and(|x| x.1 == quote) {
                        value.push(quote);
                        i += 2;
                        column += 2;
                    } else {
                        i += 1;
                        column += 1;
                        closed = true;
                        break;
                    }
                } else {
                    value.push(v);
                    if v == '\n' {
                        line += 1;
                        column = 1;
                    } else {
                        column += 1;
                    }
                    i += 1;
                }
            }
            if !closed {
                return Err(Error::new(ErrorCode::Syntax, "unterminated quoted value").at(span));
            }
            if quote == '\'' {
                Kind::String(value)
            } else {
                Kind::Quoted(value)
            }
        } else if c.is_alphabetic() || c == '_' || c == '$' {
            let start = i;
            i += 1;
            while i < chars.len()
                && (chars[i].1.is_alphanumeric() || matches!(chars[i].1, '_' | '$'))
            {
                i += 1;
            }
            column += i - start;
            Kind::Word(chars[start..i].iter().map(|x| x.1).collect())
        } else if c.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < chars.len() && (chars[i].1.is_ascii_digit() || chars[i].1 == '.') {
                i += 1;
            }
            column += i - start;
            Kind::Number(chars[start..i].iter().map(|x| x.1).collect())
        } else {
            let mut value = c.to_string();
            i += 1;
            column += 1;
            if let Some((_, next)) = chars.get(i)
                && matches!(
                    (c, *next),
                    ('<', '=') | ('>', '=') | ('!', '=') | ('<', '>') | ('|', '|')
                )
            {
                value.push(*next);
                i += 1;
                column += 1;
            }
            Kind::Symbol(value)
        };
        out.push(Token { kind, span });
    }
    out.push(Token {
        kind: Kind::End,
        span: Span {
            offset: sql.len(),
            line,
            column,
        },
    });
    Ok(out)
}
#[derive(Default)]
pub struct FlinkSqlFrontend;
impl SqlFrontend for FlinkSqlFrontend {
    fn parse(&self, sql: &str) -> Result<Vec<Statement>> {
        let mut p = Parser {
            tokens: lex(sql)?,
            pos: 0,
            query_depth: 0,
        };
        let mut out = vec![];
        while !p.end() {
            if p.eat(";") {
                continue;
            }
            out.push(p.statement()?);
            if !p.end() {
                p.expect(";")?;
            }
        }
        Ok(out)
    }
}
struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    query_depth: usize,
}
impl Parser {
    fn token(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }
    fn is(&self, s: &str) -> bool {
        match &self.token().kind {
            Kind::Word(v) => v.eq_ignore_ascii_case(s),
            Kind::Symbol(v) => v == s,
            _ => false,
        }
    }
    fn eat(&mut self, s: &str) -> bool {
        if self.is(s) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, s: &str) -> Result<()> {
        if self.eat(s) {
            Ok(())
        } else {
            Err(self.err(format!("expected {s}, found {:?}", self.token().kind)))
        }
    }
    fn err(&self, s: impl Into<String>) -> Error {
        Error::new(ErrorCode::Syntax, s).at(self.token().span.clone())
    }
    fn end(&self) -> bool {
        matches!(self.token().kind, Kind::End)
    }
    fn ident(&mut self) -> Result<String> {
        match self.token().kind.clone() {
            Kind::Word(v) | Kind::Quoted(v) => {
                self.pos += 1;
                Ok(v)
            }
            _ => Err(self.err("expected identifier")),
        }
    }
    fn name(&mut self) -> Result<String> {
        let mut n = self.ident()?;
        while self.eat(".") {
            n.push('.');
            n.push_str(&self.ident()?);
        }
        Ok(n)
    }
    fn string(&mut self) -> Result<String> {
        match self.token().kind.clone() {
            Kind::String(v) => {
                self.pos += 1;
                Ok(v)
            }
            _ => Err(self.err("expected string literal")),
        }
    }
    fn integer(&mut self) -> Result<i64> {
        match self.token().kind.clone() {
            Kind::Number(v) => {
                self.pos += 1;
                v.parse().map_err(|_| self.err("expected integer in range"))
            }
            _ => Err(self.err("expected integer")),
        }
    }
    fn statement(&mut self) -> Result<Statement> {
        if self.eat("SET") {
            if self.is(";") || self.end() {
                return Ok(Statement::Show("SET".into()));
            }
            let key = self.string()?;
            self.expect("=")?;
            let value = self.string()?;
            return Ok(Statement::Set { key, value });
        }
        if self.eat("RESET") {
            return Ok(Statement::Reset(if self.is(";") || self.end() {
                None
            } else {
                Some(self.string()?)
            }));
        }
        if self.eat("EXPLAIN") {
            self.eat("PLAN");
            self.eat("FOR");
            return Ok(Statement::Explain(Box::new(self.statement()?)));
        }
        if self.eat("CREATE") {
            let temporary = self.eat("TEMPORARY");
            if self.eat("TABLE") {
                return self.create_table(temporary);
            }
            return Err(Error::unsupported("CREATE object is not implemented")
                .at(self.token().span.clone()));
        }
        if self.eat("DROP") {
            self.expect("TABLE")?;
            let if_exists = if self.eat("IF") {
                self.expect("EXISTS")?;
                true
            } else {
                false
            };
            return Ok(Statement::DropTable {
                name: self.name()?,
                if_exists,
            });
        }
        if self.eat("SHOW") {
            return Ok(Statement::Show(self.ident()?.to_uppercase()));
        }
        if self.eat("DESCRIBE") || self.eat("DESC") {
            return Ok(Statement::Describe(self.name()?));
        }
        if self.eat("INSERT") {
            let overwrite = if self.eat("OVERWRITE") {
                true
            } else {
                self.expect("INTO")?;
                false
            };
            let table = self.name()?;
            let mut columns = vec![];
            if self.eat("(") {
                loop {
                    columns.push(self.ident()?);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.expect(")")?;
            }
            return Ok(Statement::Insert {
                table,
                columns,
                query: self.query()?,
                overwrite,
            });
        }
        if self.is("SELECT") || self.is("VALUES") || self.is("WITH") || self.is("(") {
            return Ok(Statement::Query(self.query()?));
        }
        if self.eat("EXECUTE") {
            self.expect("STATEMENT")?;
            self.expect("SET")?;
            self.expect("BEGIN")?;
            let mut statements = vec![];
            while !self.eat("END") {
                if self.end() {
                    return Err(self.err("expected END for statement set"));
                }
                statements.push(self.statement()?);
                self.expect(";")?;
            }
            return Ok(Statement::StatementSet(statements));
        }
        Err(Error::unsupported(format!(
            "statement starting with {:?} is not implemented",
            self.token().kind
        ))
        .at(self.token().span.clone()))
    }
    fn data_type(&mut self) -> Result<LogicalType> {
        let name = self.ident()?.to_uppercase();
        Ok(match name.as_str() {
            "BOOLEAN" | "BOOL" => LogicalType::Boolean,
            "INT" | "INTEGER" | "SMALLINT" | "TINYINT" => LogicalType::Int32,
            "BIGINT" => LogicalType::Int64,
            "DOUBLE" | "FLOAT" | "REAL" => LogicalType::Float64,
            "STRING" | "VARCHAR" | "CHAR" => {
                if self.eat("(") {
                    let n = self.integer()?;
                    if n <= 0 {
                        return Err(self.err("string length must be positive"));
                    }
                    self.expect(")")?;
                }
                LogicalType::Utf8
            }
            "DECIMAL" | "DEC" | "NUMERIC" => {
                let (mut precision, mut scale) = (10, 0);
                if self.eat("(") {
                    precision = self.integer()?;
                    if self.eat(",") {
                        scale = self.integer()?;
                    }
                    self.expect(")")?;
                }
                if !(1..=38).contains(&precision) || scale < 0 || scale > precision {
                    return Err(self.err("invalid DECIMAL precision or scale"));
                }
                LogicalType::Decimal {
                    precision: precision as u8,
                    scale: scale as i8,
                }
            }
            "TIMESTAMP" | "TIMESTAMP_LTZ" => {
                let precision = if self.eat("(") {
                    let p = self.integer()?;
                    self.expect(")")?;
                    p
                } else {
                    6
                };
                if !(0..=9).contains(&precision) {
                    return Err(self.err("invalid timestamp precision"));
                }
                LogicalType::Timestamp {
                    precision: precision as u8,
                    local_timezone: name == "TIMESTAMP_LTZ",
                }
            }
            _ => {
                return Err(
                    Error::unsupported(format!("type {name} is not implemented"))
                        .at(self.token().span.clone()),
                );
            }
        })
    }
    fn create_table(&mut self, temporary: bool) -> Result<Statement> {
        let if_not_exists = if self.eat("IF") {
            self.expect("NOT")?;
            self.expect("EXISTS")?;
            true
        } else {
            false
        };
        let name = self.name()?;
        self.expect("(")?;
        let (mut schema, mut watermark, mut primary_key) = (vec![], None, vec![]);
        loop {
            if self.eat("WATERMARK") {
                self.expect("FOR")?;
                let column = self.ident()?;
                self.expect("AS")?;
                let source = self.ident()?;
                if !column.eq_ignore_ascii_case(&source) {
                    return Err(Error::unsupported(
                        "watermark must reference its own event time column",
                    ));
                }
                let delay_ms = if self.eat("-") { self.interval()? } else { 0 };
                watermark = Some(Watermark { column, delay_ms });
            } else if self.eat("PRIMARY") || self.eat("CONSTRAINT") {
                if matches!(&self.tokens[self.pos - 1].kind, Kind::Word(word) if word.eq_ignore_ascii_case("CONSTRAINT"))
                {
                    self.ident()?;
                    self.expect("PRIMARY")?;
                }
                self.expect("KEY")?;
                self.expect("(")?;
                loop {
                    primary_key.push(self.ident()?);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.expect(")")?;
                self.expect("NOT")?;
                self.expect("ENFORCED")?;
            } else {
                let name = self.ident()?;
                if self.eat("AS") {
                    let computed = self.expr(0)?;
                    schema.push(Field {
                        name,
                        data_type: LogicalType::Utf8,
                        nullable: true,
                        computed: Some(computed),
                    });
                } else {
                    let data_type = self.data_type()?;
                    let nullable = if self.eat("NOT") {
                        self.expect("NULL")?;
                        false
                    } else {
                        self.eat("NULL");
                        true
                    };
                    if self.eat("COMMENT") {
                        self.string()?;
                    }
                    schema.push(Field {
                        name,
                        data_type,
                        nullable,
                        computed: None,
                    });
                }
            }
            if !self.eat(",") {
                break;
            }
        }
        self.expect(")")?;
        if self.eat("COMMENT") {
            self.string()?;
        }
        self.expect("WITH")?;
        self.expect("(")?;
        let mut options = BTreeMap::new();
        loop {
            let key = self.string()?;
            self.expect("=")?;
            let value = self.string()?;
            if options.insert(key.clone(), value).is_some() {
                return Err(Error::validation(format!("duplicate option {key}")));
            }
            if !self.eat(",") {
                break;
            }
        }
        self.expect(")")?;
        Ok(Statement::CreateTable {
            table: Table {
                name,
                schema,
                options,
                watermark,
                primary_key,
            },
            if_not_exists,
            temporary,
        })
    }
    fn interval(&mut self) -> Result<i64> {
        let span = self.token().span.clone();
        self.interval_value().map_err(|error| error.at(span))
    }
    fn interval_unit(&mut self) -> Result<interval::Unit> {
        let Kind::Word(name) = &self.token().kind else {
            return Err(self.err("expected unquoted interval unit"));
        };
        let unit = interval::Unit::parse(name)?;
        self.pos += 1;
        Ok(unit)
    }
    fn interval_value(&mut self) -> Result<i64> {
        use interval::{Qualifier, Unit};
        self.expect("INTERVAL")?;
        let sign = if self.eat("-") {
            -1
        } else {
            self.eat("+");
            1
        };
        let value = self.string()?;
        let start = self.interval_unit()?;
        let (mut leading, mut fractional) = (2, 6);
        if self.eat("(") {
            if start == Unit::Millisecond {
                return Err(self.err("native MILLISECOND interval does not take precision"));
            }
            leading = u32::try_from(self.integer()?)
                .map_err(|_| self.err("invalid interval precision"))?;
            if self.eat(",") {
                if start != Unit::Second {
                    return Err(self.err("fractional precision requires SECOND"));
                }
                fractional = u32::try_from(self.integer()?)
                    .map_err(|_| self.err("invalid interval precision"))?;
            }
            self.expect(")")?;
        }
        let end = if self.eat("TO") {
            let end = self.interval_unit()?;
            if start == Unit::Second || start == Unit::Millisecond || start == end {
                return Err(self.err("invalid compound interval qualifier"));
            }
            if self.eat("(") {
                if end != Unit::Second {
                    return Err(self.err("trailing precision requires SECOND"));
                }
                fractional = u32::try_from(self.integer()?)
                    .map_err(|_| self.err("invalid interval precision"))?;
                self.expect(")")?;
            }
            end
        } else {
            start
        };
        Qualifier {
            start,
            end,
            leading,
            fractional,
        }
        .milliseconds(&value, sign)
    }
    fn query_body(&mut self) -> Result<Query> {
        if self.eat("VALUES") {
            let rows = self.values()?;
            let width = rows.first().map_or(0, Vec::len);
            return Ok(Query {
                projection: (0..width)
                    .map(|i| NamedExpr {
                        expr: Expr::Column(format!("EXPR${i}")),
                        alias: None,
                    })
                    .collect(),
                from: Some(Relation::Values {
                    rows,
                    alias: None,
                    columns: vec![],
                }),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: false,
            });
        }
        self.expect("SELECT")?;
        let distinct = self.eat("DISTINCT");
        let mut projection = vec![];
        loop {
            let expr = self.expr(0)?;
            let alias = if self.eat("AS") || self.alias_available() {
                Some(self.ident()?)
            } else {
                None
            };
            projection.push(NamedExpr { expr, alias });
            if !self.eat(",") {
                break;
            }
        }
        let from = if self.eat("FROM") {
            Some(self.relation()?)
        } else {
            None
        };
        let filter = if self.eat("WHERE") {
            Some(self.expr(0)?)
        } else {
            None
        };
        let mut group_by = vec![];
        if self.eat("GROUP") {
            self.expect("BY")?;
            loop {
                group_by.push(self.expr(0)?);
                if !self.eat(",") {
                    break;
                }
            }
        }
        let having = if self.eat("HAVING") {
            Some(self.expr(0)?)
        } else {
            None
        };
        Ok(Query {
            projection,
            from,
            filter,
            group_by,
            having,
            order_by: vec![],
            limit: None,
            distinct,
        })
    }
    fn query_primary(&mut self) -> Result<Query> {
        if self.eat("(") {
            let query = self.query()?;
            self.expect(")")?;
            Ok(Query {
                projection: vec![NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(Relation::Subquery(Box::new(query))),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: false,
            })
        } else {
            self.query_body()
        }
    }
    fn query(&mut self) -> Result<Query> {
        if self.query_depth >= 32 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "query nesting exceeds 32",
            ));
        }
        self.query_depth += 1;
        let result = self.query_inner();
        self.query_depth -= 1;
        result
    }
    fn query_inner(&mut self) -> Result<Query> {
        if self.eat("WITH") {
            if self.is("RECURSIVE") {
                return Err(Error::unsupported("recursive WITH is not supported")
                    .at(self.token().span.clone()));
            }
            let mut definitions = vec![];
            loop {
                if definitions.len() >= 64 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "WITH exceeds 64 definitions",
                    ));
                }
                let name = self.ident()?;
                let mut columns = vec![];
                if self.eat("(") {
                    columns.push(self.ident()?);
                    while self.eat(",") {
                        columns.push(self.ident()?);
                    }
                    self.expect(")")?;
                }
                self.expect("AS")?;
                self.expect("(")?;
                let query = Box::new(self.query()?);
                self.expect(")")?;
                definitions.push(CommonTableExpression {
                    name,
                    columns,
                    query,
                });
                if !self.eat(",") {
                    break;
                }
            }
            let body = Box::new(self.query()?);
            return Ok(Query {
                projection: vec![NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(Relation::With { definitions, body }),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: false,
            });
        }
        let mut query = self.query_primary()?;
        let mut unions = 0;
        while self.eat("UNION") {
            unions += 1;
            if unions > 64 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "UNION chain exceeds 64",
                ));
            }
            let all = self.eat("ALL");
            if !all {
                self.eat("DISTINCT");
            }
            let right = self.query_primary()?;
            query = Query {
                projection: vec![NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(Relation::UnionAll {
                    left: Box::new(query),
                    right: Box::new(right),
                }),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: !all,
            };
        }
        let mut order_by = vec![];
        if self.eat("ORDER") {
            self.expect("BY")?;
            loop {
                let expr = self.expr(0)?;
                let ascending = if self.eat("DESC") {
                    false
                } else {
                    self.eat("ASC");
                    true
                };
                let nulls_first = if self.eat("NULLS") {
                    if self.eat("FIRST") {
                        Some(true)
                    } else {
                        self.expect("LAST")?;
                        Some(false)
                    }
                } else {
                    None
                };
                order_by.push(OrderExpr {
                    expr,
                    ascending,
                    nulls_first,
                });
                if !self.eat(",") {
                    break;
                }
            }
        }
        let limit = if self.eat("LIMIT") {
            Some(usize::try_from(self.integer()?).map_err(|_| self.err("negative LIMIT"))?)
        } else {
            None
        };
        query.order_by = order_by;
        query.limit = limit;
        Ok(query)
    }
    fn alias_available(&self) -> bool {
        match &self.token().kind {
            Kind::Quoted(_) => true,
            Kind::Word(v) => !matches!(
                v.to_uppercase().as_str(),
                "FROM"
                    | "WHERE"
                    | "GROUP"
                    | "HAVING"
                    | "ORDER"
                    | "LIMIT"
                    | "OFFSET"
                    | "UNION"
                    | "EXCEPT"
                    | "INTERSECT"
                    | "JOIN"
                    | "LEFT"
                    | "RIGHT"
                    | "INNER"
                    | "FULL"
                    | "ON"
                    | "OUTER"
                    | "CROSS"
                    | "USING"
                    | "NATURAL"
                    | "END"
                    | "ASC"
                    | "DESC"
                    | "NULLS"
            ),
            _ => false,
        }
    }
    fn relation(&mut self) -> Result<Relation> {
        let mut relation = self.joined_relation()?;
        while self.eat(",") {
            let right = self.joined_relation()?;
            relation = Relation::Join {
                left: Box::new(relation),
                right: Box::new(right),
                kind: JoinKind::Cross,
                constraint: JoinConstraint::None,
            };
        }
        Ok(relation)
    }
    fn joined_relation(&mut self) -> Result<Relation> {
        let mut left = self.relation_primary()?;
        loop {
            let natural = self.eat("NATURAL");
            let kind = if self.eat("INNER") {
                self.expect("JOIN")?;
                JoinKind::Inner
            } else if self.eat("LEFT") {
                self.eat("OUTER");
                self.expect("JOIN")?;
                JoinKind::Left
            } else if self.eat("RIGHT") {
                self.eat("OUTER");
                self.expect("JOIN")?;
                JoinKind::Right
            } else if self.eat("FULL") {
                self.eat("OUTER");
                self.expect("JOIN")?;
                JoinKind::Full
            } else if self.eat("CROSS") {
                self.expect("JOIN")?;
                JoinKind::Cross
            } else if self.eat("JOIN") {
                JoinKind::Inner
            } else {
                if natural {
                    return Err(self.err("NATURAL requires JOIN"));
                }
                break;
            };
            let right = self.relation_primary()?;
            let constraint = if natural {
                JoinConstraint::Natural
            } else if self.eat("ON") {
                JoinConstraint::On(self.expr(0)?)
            } else if self.eat("USING") {
                self.expect("(")?;
                let mut names = vec![self.ident()?];
                while self.eat(",") {
                    names.push(self.ident()?);
                }
                self.expect(")")?;
                JoinConstraint::Using(names)
            } else {
                JoinConstraint::None
            };
            left = Relation::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind,
                constraint,
            };
        }
        Ok(left)
    }
    fn relation_alias(&mut self, input: Relation) -> Result<Relation> {
        if self.eat("AS") || self.alias_available() {
            if matches!(input, Relation::Join { .. }) {
                return Err(self.err("a joined table requires a SELECT subquery before aliasing"));
            }
            let alias = self.ident()?;
            let mut columns = vec![];
            if self.eat("(") {
                columns.push(self.ident()?);
                while self.eat(",") {
                    columns.push(self.ident()?);
                }
                self.expect(")")?;
            }
            Ok(Relation::Alias {
                input: Box::new(input),
                alias,
                columns,
            })
        } else {
            Ok(input)
        }
    }
    fn query_ahead(&self) -> bool {
        if self.is("SELECT") || self.is("VALUES") || self.is("WITH") {
            return true;
        }
        // A parenthesized relation may contain aliases or joins. Treat it as
        // a query expression only when its closing parenthesis has a set/tail
        // continuation; otherwise retain the original relation grouping.
        if !self.is("(") {
            return false;
        }
        let mut depth = 0usize;
        for (i, token) in self.tokens.iter().enumerate().skip(self.pos) {
            match &token.kind {
                Kind::Symbol(s) if s == "(" => depth += 1,
                Kind::Symbol(s) if s == ")" => {
                    depth -= 1;
                    if depth == 0 {
                        return matches!(self.tokens.get(i+1).map(|t|&t.kind),Some(Kind::Word(s)) if matches!(s.to_uppercase().as_str(),"UNION"|"ORDER"|"LIMIT"));
                    }
                }
                _ => {}
            }
        }
        false
    }
    fn relation_primary(&mut self) -> Result<Relation> {
        let wrapped = self.is("TABLE");
        let direct = (self.is("TUMBLE") || self.is("HOP") || self.is("CUMULATE"))
            && matches!(self.tokens.get(self.pos+1).map(|t|&t.kind),Some(Kind::Symbol(s)) if s=="(");
        if wrapped || direct {
            if wrapped {
                self.expect("TABLE")?;
                self.expect("(")?;
            }
            let function = self.ident()?.to_uppercase();
            if !matches!(function.as_str(), "TUMBLE" | "HOP" | "CUMULATE") {
                return Err(Error::unsupported(format!("table function {function}")));
            }
            self.expect("(")?;
            let named = self.is("DATA");
            if named {
                self.expect("DATA")?;
                self.expect("=")?;
                self.expect(">")?;
            }
            self.expect("TABLE")?;
            let name = self.name()?;
            self.expect(",")?;
            let (time_column, size_ms, kind, offset_ms) = if named {
                let mut seen = std::collections::BTreeSet::new();
                let mut time = None;
                let mut size = None;
                let mut step = None;
                let mut offset = 0;
                loop {
                    if self.is("OFFSET") {
                        return Err(self.err("named OFFSET argument must be quoted"));
                    }
                    let arg = self.ident()?.to_uppercase();
                    let first = seen.insert(arg.clone());
                    self.expect("=")?;
                    self.expect(">")?;
                    if arg == "TIMECOL" {
                        self.expect("DESCRIPTOR")?;
                        self.expect("(")?;
                        let value = self.name()?;
                        if first {
                            time = Some(value);
                        }
                        self.expect(")")?;
                    } else {
                        let value = self.interval()?;
                        match arg.as_str() {
                            "SIZE" if first => size = Some(value),
                            "SIZE" => {}
                            "OFFSET" if first => offset = value,
                            "OFFSET" => {}
                            "STEP" if function == "CUMULATE" => {
                                if first {
                                    step = Some(value)
                                }
                            }
                            "SLIDE" if function == "HOP" => {
                                if first {
                                    step = Some(value)
                                }
                            }
                            _ => return Err(Error::validation("unknown window argument")),
                        }
                    }
                    if !self.eat(",") {
                        break;
                    }
                }
                let kind = match function.as_str() {
                    "HOP" => WindowKind::Hop {
                        slide_ms: step
                            .ok_or_else(|| Error::validation("missing SLIDE argument"))?,
                    },
                    "CUMULATE" => WindowKind::Cumulate {
                        step_ms: step.ok_or_else(|| Error::validation("missing STEP argument"))?,
                    },
                    _ => WindowKind::Tumble,
                };
                (
                    time.ok_or_else(|| Error::validation("missing TIMECOL argument"))?,
                    size.ok_or_else(|| Error::validation("missing SIZE argument"))?,
                    kind,
                    offset,
                )
            } else {
                self.expect("DESCRIPTOR")?;
                self.expect("(")?;
                let time = self.name()?;
                self.expect(")")?;
                self.expect(",")?;
                let first = self.interval()?;
                let (size, kind) = if function == "HOP" || function == "CUMULATE" {
                    self.expect(",")?;
                    (
                        self.interval()?,
                        if function == "HOP" {
                            WindowKind::Hop { slide_ms: first }
                        } else {
                            WindowKind::Cumulate { step_ms: first }
                        },
                    )
                } else {
                    (first, WindowKind::Tumble)
                };
                let offset = if self.eat(",") { self.interval()? } else { 0 };
                (time, size, kind, offset)
            };
            self.expect(")")?;
            if wrapped {
                self.expect(")")?;
            }
            WindowSpec {
                time_index: 0,
                size_ms,
                kind,
                offset_ms,
            }
            .validate()?;
            return self.relation_alias(Relation::Window {
                input: Box::new(Relation::Table { name, alias: None }),
                time_column,
                size_ms,
                kind,
                offset_ms,
            });
        }
        if self.eat("(") {
            let relation = if self.query_ahead() {
                let was_values = self.is("VALUES");
                let q = self.query()?;
                if was_values
                    && matches!(q.from, Some(Relation::Values { .. }))
                    && q.order_by.is_empty()
                    && q.limit.is_none()
                    && !q.distinct
                {
                    q.from.unwrap()
                } else {
                    Relation::Subquery(Box::new(q))
                }
            } else {
                self.relation()?
            };
            self.expect(")")?;
            // Preserve the original flat VALUES representation for streaming.
            if let Relation::Values { rows, .. } = relation {
                self.eat("AS");
                let alias = if self.alias_available() {
                    Some(self.ident()?)
                } else {
                    None
                };
                let mut columns = vec![];
                if self.eat("(") {
                    columns.push(self.ident()?);
                    while self.eat(",") {
                        columns.push(self.ident()?);
                    }
                    self.expect(")")?;
                }
                return Ok(Relation::Values {
                    rows,
                    alias,
                    columns,
                });
            }
            return self.relation_alias(relation);
        }
        let name = self.name()?;
        let alias = if self.eat("AS") || self.alias_available() {
            Some(self.ident()?)
        } else {
            None
        };
        if let Some(alias) = alias.as_ref()
            && self.eat("(")
        {
            let mut columns = vec![self.ident()?];
            while self.eat(",") {
                columns.push(self.ident()?);
            }
            self.expect(")")?;
            return Ok(Relation::Alias {
                input: Box::new(Relation::Table { name, alias: None }),
                alias: alias.clone(),
                columns,
            });
        }
        Ok(Relation::Table { name, alias })
    }
    fn values(&mut self) -> Result<Vec<Vec<Expr>>> {
        let mut rows = vec![];
        loop {
            self.expect("(")?;
            let mut row = vec![];
            loop {
                row.push(self.expr(0)?);
                if !self.eat(",") {
                    break;
                }
            }
            self.expect(")")?;
            rows.push(row);
            if !self.eat(",") {
                break;
            }
        }
        Ok(rows)
    }
    fn expr(&mut self, min: u8) -> Result<Expr> {
        let mut left = if self.eat("NOT") {
            Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(self.expr(3)?),
            }
        } else if self.eat("-") {
            Expr::Unary {
                op: UnaryOp::Negate,
                expr: Box::new(self.expr(8)?),
            }
        } else if self.eat("+") {
            self.expr(8)?
        } else {
            self.atom()?
        };
        loop {
            if min <= 3 && self.eat("IS") {
                let negated = self.eat("NOT");
                self.expect("NULL")?;
                left = Expr::IsNull {
                    expr: Box::new(left),
                    negated,
                };
                continue;
            }
            let save = self.pos;
            let negated = if min <= 3 { self.eat("NOT") } else { false };
            if min <= 3 && self.eat("BETWEEN") {
                let low = self.expr(4)?;
                self.expect("AND")?;
                let high = self.expr(4)?;
                left = Expr::Between {
                    expr: Box::new(left),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated,
                };
                continue;
            }
            if min <= 3 && self.eat("IN") {
                self.expect("(")?;
                let mut list = vec![];
                loop {
                    list.push(self.expr(0)?);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.expect(")")?;
                left = Expr::InList {
                    expr: Box::new(left),
                    list,
                    negated,
                };
                continue;
            }
            self.pos = save;
            let op = if self.is("OR") {
                Some((1, BinaryOp::Or))
            } else if self.is("AND") {
                Some((2, BinaryOp::And))
            } else if self.is("=") {
                Some((3, BinaryOp::Eq))
            } else if self.is("<>") || self.is("!=") {
                Some((3, BinaryOp::NotEq))
            } else if self.is("<") {
                Some((3, BinaryOp::Lt))
            } else if self.is("<=") {
                Some((3, BinaryOp::LtEq))
            } else if self.is(">") {
                Some((3, BinaryOp::Gt))
            } else if self.is(">=") {
                Some((3, BinaryOp::GtEq))
            } else if self.is("||") {
                Some((4, BinaryOp::Concat))
            } else if self.is("+") {
                Some((5, BinaryOp::Add))
            } else if self.is("-") {
                Some((5, BinaryOp::Subtract))
            } else if self.is("*") {
                Some((6, BinaryOp::Multiply))
            } else if self.is("/") {
                Some((6, BinaryOp::Divide))
            } else if self.is("%") {
                Some((6, BinaryOp::Modulo))
            } else {
                None
            };
            let Some((precedence, op)) = op else {
                break;
            };
            if precedence < min {
                break;
            }
            self.pos += 1;
            let right = self.expr(precedence + 1)?;
            left = Expr::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        Ok(left)
    }
    fn atom(&mut self) -> Result<Expr> {
        if self.eat("(") {
            let e = self.expr(0)?;
            self.expect(")")?;
            return Ok(e);
        }
        if self.eat("*") {
            return Ok(Expr::Wildcard);
        }
        if self.eat("NULL") {
            return Ok(Expr::Literal(Value::Null));
        }
        if self.eat("TRUE") {
            return Ok(Expr::Literal(Value::Boolean(true)));
        }
        if self.eat("FALSE") {
            return Ok(Expr::Literal(Value::Boolean(false)));
        }
        if self.eat("CASE") {
            let operand = if self.is("WHEN") {
                None
            } else {
                Some(self.expr(0)?)
            };
            let mut branches = vec![];
            while self.eat("WHEN") {
                let value = self.expr(0)?;
                let condition = if let Some(operand) = &operand {
                    Expr::Binary {
                        left: Box::new(operand.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(value),
                    }
                } else {
                    value
                };
                self.expect("THEN")?;
                branches.push((condition, self.expr(0)?));
            }
            let otherwise = if self.eat("ELSE") {
                self.expr(0)?
            } else {
                Expr::Literal(Value::Null)
            };
            if branches.is_empty() {
                return Err(self.err("CASE requires at least one WHEN"));
            }
            self.expect("END")?;
            return Ok(Expr::Case {
                branches,
                otherwise: Box::new(otherwise),
            });
        }
        if self.eat("CAST") {
            self.expect("(")?;
            let expr = self.expr(0)?;
            self.expect("AS")?;
            let data_type = self.data_type()?;
            self.expect(")")?;
            return Ok(Expr::Cast {
                expr: Box::new(expr),
                data_type,
            });
        }
        match self.token().kind.clone() {
            Kind::String(v) => {
                self.pos += 1;
                Ok(Expr::Literal(Value::String(v)))
            }
            Kind::Number(v) => {
                self.pos += 1;
                if let Some((a, b)) = v.split_once('.') {
                    let raw = format!("{a}{b}")
                        .parse::<i128>()
                        .map_err(|_| self.err("invalid decimal literal"))?;
                    let precision = a.len() + b.len();
                    if precision > 38 {
                        return Err(self.err("decimal precision exceeds 38"));
                    }
                    // Preserve lexical precision, including integer leading zeros.
                    Ok(Expr::Cast {
                        expr: Box::new(Expr::Literal(Value::Decimal(raw, b.len() as i8))),
                        data_type: LogicalType::Decimal {
                            precision: precision as u8,
                            scale: b.len() as i8,
                        },
                    })
                } else {
                    Ok(Expr::Literal(Value::Int(
                        v.parse()
                            .map_err(|_| self.err("integer literal overflow"))?,
                    )))
                }
            }
            Kind::Word(_) | Kind::Quoted(_) => {
                let mut name = self.ident()?;
                while self.eat(".") {
                    name.push('.');
                    if self.eat("*") {
                        name.push('*');
                        break;
                    }
                    name.push_str(&self.ident()?);
                }
                if self.eat("(") {
                    let distinct = self.eat("DISTINCT");
                    let mut args = vec![];
                    if !self.eat(")") {
                        loop {
                            args.push(self.expr(0)?);
                            if name.eq_ignore_ascii_case("SUBSTRING")
                                && args.len() == 1
                                && self.eat("FROM")
                            {
                                args.push(self.expr(0)?);
                                if self.eat("FOR") {
                                    args.push(self.expr(0)?);
                                }
                                break;
                            }
                            if !self.eat(",") {
                                break;
                            }
                        }
                        self.expect(")")?;
                    }
                    Ok(Expr::Call {
                        name: name.to_uppercase(),
                        args,
                        distinct,
                    })
                } else if name.eq_ignore_ascii_case("TIMESTAMP")
                    && matches!(self.token().kind, Kind::String(_))
                {
                    Ok(Expr::Cast {
                        expr: Box::new(Expr::Literal(Value::String(self.string()?))),
                        data_type: LogicalType::Timestamp {
                            precision: 3,
                            local_timezone: false,
                        },
                    })
                } else {
                    Ok(Expr::Column(name))
                }
            }
            _ => Err(self.err("expected expression")),
        }
    }
}
