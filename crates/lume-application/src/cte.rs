//! Lexically scoped, nonrecursive SQL query bindings. CTE names are resolved
//! before physical planning; no CTE is inserted into the external Catalog.
use crate::*;
use std::{collections::BTreeSet, sync::Arc};
#[derive(Clone)]
struct Binding {
    id: u32,
    query: Query,
    columns: Vec<String>,
    nodes: usize,
}
type Scope = BTreeMap<String, Arc<Binding>>;
pub(crate) fn resolve(
    query: &Query,
    catalog: &impl CatalogRepository,
    config: &SessionConfig,
) -> Result<Query> {
    Resolver {
        catalog,
        config,
        expanded_nodes: 0,
        next_binding: 0,
    }
    .query(query, &Scope::new())
}
struct Resolver<'a, C> {
    catalog: &'a C,
    config: &'a SessionConfig,
    expanded_nodes: usize,
    next_binding: u32,
}
impl<C: CatalogRepository> Resolver<'_, C> {
    fn charge(&mut self, n: usize) -> Result<()> {
        self.expanded_nodes = self
            .expanded_nodes
            .checked_add(n)
            .ok_or_else(|| Error::new(ErrorCode::ResourceExhausted, "CTE expansion overflow"))?;
        if self.expanded_nodes > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "CTE expansion exceeds 4096 draft nodes",
            ));
        }
        Ok(())
    }
    fn query(&mut self, query: &Query, scope: &Scope) -> Result<Query> {
        self.charge(1)?;
        // The parser's WITH prefix wrapper is an identity query. Removing only
        // that wrapper keeps ORDER/LIMIT/DISTINCT on the original body query.
        if let Some(Relation::With { definitions, body }) = &query.from
            && query.projection
                == [NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }]
            && query.filter.is_none()
            && query.group_by.is_empty()
            && query.having.is_none()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && !query.distinct
        {
            return self.with(definitions, body, scope);
        }
        let mut out = query.clone();
        out.from = query
            .from
            .as_ref()
            .map(|r| self.relation(r, scope))
            .transpose()?;
        relational::validate_query_shape(&out)?;
        Ok(out)
    }
    fn with(
        &mut self,
        definitions: &[CommonTableExpression],
        body: &Query,
        outer: &Scope,
    ) -> Result<Query> {
        let mut scope = outer.clone();
        for d in definitions {
            if d.name.is_empty() {
                return Err(Error::validation("empty CTE name"));
            }
            let mut columns = BTreeSet::new();
            if d.columns.iter().any(|c| c.is_empty() || !columns.insert(c)) {
                return Err(Error::validation("duplicate or empty CTE column alias"));
            }
            // Capture only earlier/outer definitions, including a same-name
            // predecessor. A later binding cannot capture a Catalog leaf.
            let query = self.query(&d.query, &scope)?;
            let mut config = self.config.clone();
            if config.mode != ExecutionMode::Streaming {
                config.mode = ExecutionMode::Batch;
            }
            let plan = compile(&query, None, self.catalog, &config)?;
            if d.columns.is_empty() {
                let mut seen = BTreeSet::new();
                if plan.output_schema.iter().any(|f| !seen.insert(&f.name)) {
                    return Err(Error::validation(
                        "CTE query has duplicate output names; specify a column alias list",
                    ));
                }
            }
            if !d.columns.is_empty() && d.columns.len() != plan.output_schema.len() {
                return Err(Error::validation("CTE column alias count mismatch"));
            }
            let nodes = relational::validate_query_shape(&query)?.0;
            let id = self.next_binding;
            self.next_binding += 1;
            scope.insert(
                d.name.clone(),
                Arc::new(Binding {
                    id,
                    query,
                    columns: d.columns.clone(),
                    nodes,
                }),
            );
        }
        self.query(body, &scope)
    }
    fn relation(&mut self, relation: &Relation, scope: &Scope) -> Result<Relation> {
        self.charge(1)?;
        Ok(match relation {
            Relation::Table { name, alias } if scope.contains_key(name) => {
                let b = &scope[name];
                self.charge(b.nodes + 2)?;
                // Already resolved at declaration. Do not revisit physical
                // Table leaves under the reference site's (possibly shadowing) scope.
                Relation::Alias {
                    input: Box::new(Relation::CteRef {
                        binding: b.id,
                        query: Box::new(b.query.clone()),
                        columns: b.columns.clone(),
                    }),
                    alias: alias.clone().unwrap_or_else(|| name.clone()),
                    columns: vec![],
                }
            }
            Relation::With { definitions, body } => {
                Relation::Subquery(Box::new(self.with(definitions, body, scope)?))
            }
            Relation::UnionAll { left, right } => Relation::UnionAll {
                left: Box::new(self.query(left, scope)?),
                right: Box::new(self.query(right, scope)?),
            },
            Relation::Subquery(q) => Relation::Subquery(Box::new(self.query(q, scope)?)),
            Relation::Alias {
                input,
                alias,
                columns,
            } => Relation::Alias {
                input: Box::new(self.relation(input, scope)?),
                alias: alias.clone(),
                columns: columns.clone(),
            },
            Relation::Join {
                left,
                right,
                kind,
                constraint,
            } => Relation::Join {
                left: Box::new(self.relation(left, scope)?),
                right: Box::new(self.relation(right, scope)?),
                kind: *kind,
                constraint: constraint.clone(),
            },
            Relation::Window {
                input,
                time_column,
                size_ms,
                kind,
                offset_ms,
            } => Relation::Window {
                input: Box::new(self.relation(input, scope)?),
                time_column: time_column.clone(),
                size_ms: *size_ms,
                kind: *kind,
                offset_ms: *offset_ms,
            },
            r => r.clone(),
        })
    }
}

/// Final result labels are unique in Flink, independently of input binding.
/// Ambiguous ORDER BY names have already failed during binding.
pub(crate) fn unique_names<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut used = BTreeSet::new();
    names
        .into_iter()
        .map(|base| {
            let mut name = base.to_owned();
            let mut suffix = 0;
            while used.contains(&name) {
                name = format!("{base}{suffix}");
                suffix += 1;
            }
            used.insert(name.clone());
            name
        })
        .collect()
}
pub(crate) fn unique_result_names(plan: &mut PhysicalPlan) {
    let names = unique_names(plan.output_schema.iter().map(|f| f.name.as_str()));
    for ((field, projection), name) in plan
        .output_schema
        .iter_mut()
        .zip(&mut plan.projection)
        .zip(names)
    {
        field.name = name.clone();
        projection.alias = Some(name);
    }
    plan.nodes = crate::plan_nodes(plan);
}
