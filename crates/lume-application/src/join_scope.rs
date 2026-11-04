//! SQL namespaces are separate from the physical concatenated Join port.
//! USING/NATURAL merge unqualified keys while retaining each qualified input.
use crate::{expression, relational, *};
use lume_core::*;

#[derive(Clone)]
struct Column {
    name: String,
    expr: Expr,
}
#[derive(Clone, Default)]
pub(crate) struct Scope {
    visible: Vec<Column>,
    raw: Vec<Column>,
    select_keys: BTreeMap<String, Expr>,
    group_keys: BTreeMap<String, Expr>,
    qualified: Vec<Column>,
    pub merged: bool,
}
pub(crate) struct BoundInput {
    pub input: RelInput,
    pub scope: Scope,
}
impl Scope {
    pub fn append_window_fields(&mut self, fields: &[Field], offset: usize) {
        for (i, f) in fields.iter().enumerate() {
            let column = Column {
                name: f.name.clone(),
                expr: Expr::InputRef(offset + i),
            };
            self.visible.push(column.clone());
            self.raw.push(column);
        }
    }
    fn leaf(schema: &Schema) -> Self {
        let visible: Vec<Column> = schema
            .iter()
            .enumerate()
            .map(|(i, f)| Column {
                name: f.name.rsplit('.').next().unwrap().into(),
                expr: Expr::InputRef(i),
            })
            .collect();
        let qualified = schema
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name.contains('.'))
            .map(|(i, f)| Column {
                name: f.name.clone(),
                expr: Expr::InputRef(i),
            })
            .collect();
        Self {
            raw: visible.clone(),
            visible,
            select_keys: BTreeMap::new(),
            group_keys: BTreeMap::new(),
            qualified,
            merged: false,
        }
    }
    fn shift(mut self, offset: usize) -> Result<Self> {
        for column in self
            .visible
            .iter_mut()
            .chain(&mut self.qualified)
            .chain(&mut self.raw)
        {
            column.expr = column
                .expr
                .rewrite_inputs(&mut |i| Ok(Expr::InputRef(i + offset)))?;
        }
        for expr in self
            .select_keys
            .values_mut()
            .chain(self.group_keys.values_mut())
        {
            *expr = expr.rewrite_inputs(&mut |i| Ok(Expr::InputRef(i + offset)))?;
        }
        Ok(self)
    }
    fn concatenate(&self, right: &Self) -> Self {
        Self {
            visible: self.visible.iter().chain(&right.visible).cloned().collect(),
            raw: self.raw.iter().chain(&right.raw).cloned().collect(),
            select_keys: BTreeMap::new(),
            group_keys: BTreeMap::new(),
            qualified: self
                .qualified
                .iter()
                .chain(&right.qualified)
                .cloned()
                .collect(),
            merged: self.merged || right.merged,
        }
    }
    fn column(&self, name: &str) -> Result<&Column> {
        let qualified = name.contains('.');
        let columns = if qualified {
            &self.qualified
        } else {
            &self.raw
        };
        let mut matches = columns.iter().filter(|c| {
            c.name.eq_ignore_ascii_case(name)
                || qualified
                    && c.name
                        .to_lowercase()
                        .ends_with(&format!(".{}", name.to_lowercase()))
        });
        let column = matches
            .next()
            .ok_or_else(|| Error::validation(format!("unknown column '{name}'")))?;
        if matches.next().is_some() {
            return Err(Error::validation(format!("ambiguous column '{name}'")));
        }
        Ok(column)
    }
    pub fn bind(&self, expr: &Expr, schema: &Schema) -> Result<Expr> {
        expression::bind_columns(expr, schema, &|name| {
            if let Some(expr) = self.select_keys.get(&name.to_lowercase()) {
                return Ok(expr.clone());
            }
            Ok(self.column(name)?.expr.clone())
        })
    }
    pub fn bind_raw(&self, expr: &Expr, schema: &Schema) -> Result<Expr> {
        expression::bind_columns(expr, schema, &|name| Ok(self.column(name)?.expr.clone()))
    }
    pub fn bind_group(&self, expr: &Expr, schema: &Schema) -> Result<Expr> {
        expression::bind_columns(expr, schema, &|name| {
            if let Some(expr) = self.group_keys.get(&name.to_lowercase()) {
                return Ok(expr.clone());
            }
            Ok(self.column(name)?.expr.clone())
        })
    }
    pub fn order(
        &self,
        expr: &Expr,
        input: &Schema,
        projection: &[NamedExpr],
        output: &Schema,
    ) -> Result<Expr> {
        let mut qualified = false;
        expr.visit(&mut |e| qualified |= matches!(e,Expr::Column(n) if n.contains('.')));
        if !qualified {
            return bind(expr, output);
        }
        let bound = self.bind(expr, input)?;
        if let Some(i) = projection.iter().position(|p| p.expr == bound) {
            return Ok(Expr::InputRef(i));
        }
        bound.rewrite_inputs(&mut |i| {
            projection
                .iter()
                .position(|p| p.expr == Expr::InputRef(i))
                .map(Expr::InputRef)
                .ok_or_else(|| {
                    Error::unsupported("ORDER BY input column must be present in the projection")
                })
        })
    }
    pub fn star(&self, qualifier: Option<&str>) -> Result<Vec<NamedExpr>> {
        let columns = if qualifier.is_some() {
            &self.qualified
        } else {
            &self.visible
        };
        let items: Vec<_> = columns
            .iter()
            .filter(|column| {
                qualifier.is_none_or(|q| {
                    column.name.rsplit_once('.').is_some_and(|(prefix, _)| {
                        prefix.eq_ignore_ascii_case(q)
                            || prefix
                                .to_lowercase()
                                .ends_with(&format!(".{}", q.to_lowercase()))
                    })
                })
            })
            .map(|column| NamedExpr {
                expr: column.expr.clone(),
                alias: Some(column.name.rsplit('.').next().unwrap().into()),
            })
            .collect();
        if qualifier.is_some() && items.is_empty() {
            return Err(Error::validation("unknown wildcard relation qualifier"));
        }
        Ok(items)
    }
}

fn coalesce(left: &Expr, right: &Expr, schema: &Schema) -> Result<Expr> {
    bind(
        &Expr::Call {
            name: "COALESCE".into(),
            args: vec![left.clone(), right.clone()],
            distinct: false,
        },
        schema,
    )
}

pub(crate) fn input(
    from: &Relation,
    catalog: &impl CatalogRepository,
    config: &SessionConfig,
) -> Result<BoundInput> {
    let Relation::Join {
        left,
        right,
        kind,
        constraint,
    } = from
    else {
        let input = relational::leaf_input(from, catalog, config)?;
        return Ok(BoundInput {
            scope: Scope::leaf(&input.schema),
            input,
        });
    };
    let left = input(left, catalog, config)?;
    let right = input(right, catalog, config)?;
    let right_scope = right.scope.shift(left.input.schema.len())?;
    let scope = left.scope.concatenate(&right_scope);
    let mut schema = left.input.schema.clone();
    schema.extend(right.input.schema.clone());
    let mut merged = scope.clone();
    let mut condition = match constraint {
        JoinConstraint::On(expr) => {
            if *kind == JoinKind::Cross {
                return Err(Error::validation("CROSS JOIN does not accept ON"));
            }
            let expr = scope.bind_raw(expr, &schema)?;
            if expr.aggregate() || infer(&expr, &schema)? != LogicalType::Boolean {
                return Err(Error::validation(
                    "JOIN ON requires a nonaggregate BOOLEAN expression",
                ));
            }
            Some(expr)
        }
        JoinConstraint::None if *kind == JoinKind::Cross => None,
        JoinConstraint::None => return Err(Error::validation("JOIN requires ON")),
        JoinConstraint::Using(_) | JoinConstraint::Natural => {
            if *kind == JoinKind::Cross {
                return Err(Error::validation(
                    "CROSS JOIN does not accept USING/NATURAL",
                ));
            }
            let names = match constraint {
                JoinConstraint::Using(names) if !names.is_empty() => names.clone(),
                JoinConstraint::Using(_) => {
                    return Err(Error::validation("USING requires columns"));
                }
                _ => left
                    .scope
                    .visible
                    .iter()
                    .filter(|c| {
                        right_scope
                            .visible
                            .iter()
                            .any(|r| r.name.eq_ignore_ascii_case(&c.name))
                    })
                    .map(|c| c.name.clone())
                    .collect(),
            };
            let mut seen = std::collections::BTreeSet::new();
            let mut keys = vec![];
            let mut left_used = std::collections::BTreeSet::new();
            let mut right_used = std::collections::BTreeSet::new();
            if matches!(constraint, JoinConstraint::Using(_)) {
                merged.select_keys = left.scope.select_keys.clone();
                merged.group_keys = left.scope.group_keys.clone();
            }
            let mut condition = Expr::Literal(Value::Boolean(true));
            for name in names {
                if !seen.insert(name.to_lowercase()) {
                    continue;
                }
                let (li, l) = left
                    .scope
                    .visible
                    .iter()
                    .enumerate()
                    .find(|(_, c)| c.name.eq_ignore_ascii_case(&name))
                    .ok_or_else(|| Error::validation(format!("unknown USING column '{name}'")))?;
                let (ri, r) = right_scope
                    .visible
                    .iter()
                    .enumerate()
                    .find(|(_, c)| c.name.eq_ignore_ascii_case(&name))
                    .ok_or_else(|| Error::validation(format!("unknown USING column '{name}'")))?;
                left_used.insert(li);
                right_used.insert(ri);
                let raw_left = left
                    .scope
                    .raw
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&name))
                    .expect("visible USING key has raw input");
                let raw_right = right_scope
                    .raw
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&name))
                    .expect("visible USING key has raw input");
                let equal = bind(
                    &Expr::Binary {
                        left: Box::new(raw_left.expr.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(raw_right.expr.clone()),
                    },
                    &schema,
                )?;
                condition = Expr::Binary {
                    left: Box::new(condition),
                    op: BinaryOp::And,
                    right: Box::new(equal),
                };
                let expr = coalesce(&l.expr, &r.expr, &schema)?;
                if matches!(constraint, JoinConstraint::Using(_)) {
                    let originals: Vec<_> = scope
                        .raw
                        .iter()
                        .filter(|c| c.name.eq_ignore_ascii_case(&name))
                        .take(2)
                        .collect();
                    merged.group_keys.insert(
                        name.to_lowercase(),
                        coalesce(&raw_left.expr, &raw_right.expr, &schema)?,
                    );
                    merged.select_keys.insert(
                        name.to_lowercase(),
                        coalesce(&originals[0].expr, &originals[1].expr, &schema)?,
                    );
                }
                keys.push(Column { name, expr });
            }
            keys.extend(
                left.scope
                    .visible
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !left_used.contains(i))
                    .map(|(_, c)| c.clone()),
            );
            keys.extend(
                right_scope
                    .visible
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !right_used.contains(i))
                    .map(|(_, c)| c.clone()),
            );
            merged.visible = keys;
            merged.merged = true;
            Some(condition)
        }
    };
    // SQL comparisons identify both float zeros. Routing v1 and old scalar
    // comparison use bit identity/total order. Adding +0.0 to comparison-only
    // operands normalizes signed zero and conservatively keeps floating keys
    // in the residual, using operators understood by historical Workers.
    fn float_residual(expr: &mut Expr, schema: &Schema) -> Result<()> {
        if let Expr::Binary { left, op, right } = expr {
            float_residual(left, schema)?;
            float_residual(right, schema)?;
            if matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
            ) {
                for side in [left, right] {
                    if infer(side, schema)? == LogicalType::Float64 {
                        **side = Expr::Binary {
                            left: Box::new((**side).clone()),
                            op: BinaryOp::Add,
                            right: Box::new(Expr::Literal(Value::Float(0.0))),
                        };
                    }
                }
            }
        }
        Ok(())
    }
    if let Some(predicate) = &mut condition {
        float_residual(predicate, &schema)?;
    }
    Ok(BoundInput {
        input: RelInput::join(left.input, right.input, *kind, condition)?,
        scope: merged,
    })
}
