//! Name binding and type checking for bounded relational inputs.
use crate::*;
use lume_core::*;
/// Check draft structure iteratively before recursively binding branches.
/// This also covers custom frontends that supply an AST without the SQL parser.
pub(crate) fn validate_query_shape(query: &Query) -> Result<(usize, bool)> {
    enum Node<'a> {
        Query(&'a Query),
        Relation(&'a Relation),
    }
    let mut pending = vec![(Node::Query(query), 0)];
    let mut nodes = 0;
    let mut with = false;
    while let Some((node, depth)) = pending.pop() {
        nodes += 1;
        if nodes > 256 || depth > 32 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "query relation tree exceeds depth or node limits",
            ));
        }
        match node {
            Node::Query(q) => {
                if let Some(r) = &q.from {
                    pending.push((Node::Relation(r), depth + 1));
                }
            }
            Node::Relation(r) => match r {
                Relation::With { definitions, body } => {
                    with = true;
                    pending.push((Node::Query(body), depth + 1));
                    for d in definitions {
                        pending.push((Node::Query(&d.query), depth + 1));
                    }
                }
                Relation::UnionAll { left, right } => {
                    pending.push((Node::Query(right), depth + 1));
                    pending.push((Node::Query(left), depth + 1));
                }
                Relation::Join { left, right, .. } => {
                    pending.push((Node::Relation(right), depth + 1));
                    pending.push((Node::Relation(left), depth + 1));
                }
                Relation::Alias { input, .. } | Relation::Window { input, .. } => {
                    pending.push((Node::Relation(input), depth + 1))
                }
                Relation::CteRef { query: q, .. } | Relation::Subquery(q) => {
                    pending.push((Node::Query(q), depth + 1))
                }
                _ => {}
            },
        }
    }
    Ok((nodes, with))
}
// New SQL infers public nullability at the planning boundary; old serialized
// plans retain their stored schemas. A materialized group is nonempty, unlike
// an ungrouped aggregate, which may receive no rows.
fn nullable(expr: &Expr, schema: &Schema, grouped: bool) -> bool {
    let n = |e: &Expr| nullable(e, schema, grouped);
    match expr {
        Expr::InputRef(i) => schema.get(*i).is_none_or(|f| f.nullable),
        Expr::Literal(v) => v.is_null(),
        Expr::Cast { expr, .. } | Expr::Unary { expr, .. } => n(expr),
        Expr::IsNull { .. } => false,
        Expr::Binary { left, right, .. } => n(left) || n(right),
        Expr::Between {
            expr, low, high, ..
        } => n(expr) || n(low) || n(high),
        Expr::InList { expr, list, .. } => n(expr) || list.iter().any(n),
        Expr::Call { name, .. } if name == "COUNT" => false,
        Expr::Call { name, args, .. } if name == "COALESCE" => args.iter().all(n),
        Expr::Call { name, args, .. } if matches!(name.as_str(), "SUM" | "MIN" | "MAX" | "AVG") => {
            !grouped || args.iter().any(n)
        }
        Expr::Call { name, args, .. }
            if name == DECIMAL_ARITHMETIC_V1
                || matches!(
                    name.as_str(),
                    "ABS" | "UPPER" | "LOWER" | "CHAR_LENGTH" | "LENGTH" | "SUBSTRING" | "CONCAT"
                ) =>
        {
            args.iter().any(n)
        }
        Expr::Case {
            branches,
            otherwise,
        } => branches.iter().any(|(_, e)| n(e)) || n(otherwise),
        _ => true,
    }
}
pub(crate) fn port_nullability(plan: &mut PhysicalPlan) {
    fn input(node: &mut RelInput) {
        match &mut node.kind {
            RelInputKind::Shared { input: child, .. } => {
                input(child);
                node.schema = child.schema.clone();
            }
            RelInputKind::Kernel {
                plan,
                qualifier,
                columns,
            } => {
                port_nullability(plan);
                node.schema = RelInput::qualified_schema(
                    &columns
                        .iter()
                        .map(|i| plan.output_schema[*i].clone())
                        .collect(),
                    qualifier.as_deref(),
                );
            }
            RelInputKind::UnionAll { left, right } => {
                input(left);
                input(right);
                node.schema =
                    RelInput::union_schema(&left.schema, &right.schema).expect("aligned UNION");
            }
            RelInputKind::Join {
                left, right, kind, ..
            } => {
                input(left);
                input(right);
                node.schema = RelInput::join_schema(&left.schema, &right.schema, *kind);
            }
        }
    }
    match &mut plan.source {
        SourcePlan::Relational(node) => {
            input(node);
            let suffix = if plan.window.is_some() {
                plan.input_schema[node.schema.len()..].to_vec()
            } else {
                vec![]
            };
            plan.input_schema = node.schema.iter().cloned().chain(suffix).collect();
        }
        SourcePlan::Values { schema, rows } => {
            for (i, field) in schema.iter_mut().enumerate() {
                field.nullable = rows.iter().any(|row| nullable(&row[i], &vec![], false));
                plan.input_schema[i].nullable = field.nullable;
            }
        }
        _ => {}
    }
    for (field, item) in plan.output_schema.iter_mut().zip(&plan.projection) {
        field.nullable = nullable(&item.expr, &plan.input_schema, !plan.group_by.is_empty());
    }
}
pub(crate) fn leaf_input(
    from: &Relation,
    catalog: &impl CatalogRepository,
    config: &SessionConfig,
) -> Result<RelInput> {
    match from {
        Relation::CteRef {
            binding,
            query,
            columns,
        } => {
            let mut cfg = config.clone();
            cfg.mode = if config.mode == ExecutionMode::Streaming {
                ExecutionMode::Streaming
            } else {
                ExecutionMode::Batch
            };
            let mut plan = compile(query, None, catalog, &cfg)?;
            if !columns.is_empty() {
                if columns.len() != plan.output_schema.len() {
                    return Err(Error::validation("CTE column count mismatch"));
                }
                for (field, (item, name)) in plan
                    .output_schema
                    .iter_mut()
                    .zip(plan.projection.iter_mut().zip(columns))
                {
                    field.name = name.clone();
                    item.alias = Some(name.clone());
                }
            }
            plan.nodes = crate::plan_nodes(&plan);
            let input = RelInput::kernel(plan, None)?;
            if config.mode == ExecutionMode::Streaming {
                Ok(input)
            } else {
                RelInput::shared(*binding, input)
            }
        }
        Relation::UnionAll { left, right } => {
            let mut cfg = config.clone();
            cfg.mode = if config.mode == ExecutionMode::Streaming {
                ExecutionMode::Streaming
            } else {
                ExecutionMode::Batch
            };
            let mut l = compile(left, None, catalog, &cfg)?;
            let mut r = compile(right, None, catalog, &cfg)?;
            port_nullability(&mut l);
            port_nullability(&mut r);
            if l.output_schema.len() != r.output_schema.len() {
                return Err(Error::validation("UNION column count mismatch"));
            }
            let schema = l
                .output_schema
                .iter()
                .zip(&r.output_schema)
                .map(|(a, b)| {
                    Ok(Field {
                        name: a.name.clone(),
                        data_type: expression::common_type(&a.data_type, &b.data_type)?,
                        nullable: a.nullable || b.nullable,
                        computed: None,
                    })
                })
                .collect::<Result<Schema>>()?;
            fn align(plan: PhysicalPlan, schema: &Schema) -> Result<RelInput> {
                let mode = plan.mode;
                let boundedness = plan.boundedness;
                let changelog = plan.changelog.clone();
                let input_schema = plan.output_schema.clone();
                let source = SourcePlan::Relational(Box::new(RelInput::kernel(plan, None)?));
                let projection = input_schema
                    .iter()
                    .zip(schema)
                    .enumerate()
                    .map(|(i, (a, b))| NamedExpr {
                        expr: if a.data_type == b.data_type {
                            Expr::InputRef(i)
                        } else {
                            Expr::Cast {
                                expr: Box::new(Expr::InputRef(i)),
                                data_type: b.data_type.clone(),
                            }
                        },
                        alias: Some(b.name.clone()),
                    })
                    .collect();
                let mut plan = PhysicalPlan {
                    mode,
                    source,
                    input_schema,
                    window: None,
                    projection,
                    filter: None,
                    group_by: vec![],
                    having: None,
                    order_by: vec![],
                    limit: None,
                    distinct: false,
                    output_schema: schema.clone(),
                    sink: None,
                    nodes: vec![],
                    boundedness,
                    changelog,
                    aggregate: false,
                };
                port_nullability(&mut plan);
                plan.nodes = crate::plan_nodes(&plan);
                RelInput::kernel(plan, None)
            }
            RelInput::union_all(align(l, &schema)?, align(r, &schema)?)
        }
        Relation::Join { .. } => unreachable!("joins are bound with their SQL namespace"),
        Relation::Subquery(query) => {
            let mut config = config.clone();
            config.mode = if config.mode == ExecutionMode::Streaming {
                ExecutionMode::Streaming
            } else {
                ExecutionMode::Batch
            };
            RelInput::kernel(compile(query, None, catalog, &config)?, None)
        }
        _ => {
            let (relation, qualifier, columns) = match from {
                Relation::Table { name, alias } => (
                    from.clone(),
                    Some(alias.clone().unwrap_or_else(|| name.clone())),
                    vec![],
                ),
                Relation::Values { alias, .. } => (from.clone(), alias.clone(), vec![]),
                Relation::Alias {
                    input,
                    alias,
                    columns,
                } => (input.as_ref().clone(), Some(alias.clone()), columns.clone()),
                _ => (from.clone(), None, vec![]),
            };
            if qualifier.as_ref().is_some_and(|q| q.is_empty()) {
                return Err(Error::validation("empty relation qualifier"));
            }
            let query = Query {
                projection: vec![NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(relation),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: false,
            };
            let mut child_config = config.clone();
            child_config.mode = if config.mode == ExecutionMode::Streaming {
                ExecutionMode::Streaming
            } else {
                ExecutionMode::Batch
            };
            let mut plan = compile(&query, None, catalog, &child_config)?;
            if plan.output_schema.iter().any(|f| f.name.contains('.')) {
                return Err(Error::unsupported(
                    "dots in relational input column names require structured identifier support",
                ));
            }
            if !columns.is_empty() {
                if columns.len() != plan.output_schema.len() {
                    return Err(Error::validation("relation alias column count mismatch"));
                }
                for (i, name) in columns.iter().enumerate() {
                    plan.output_schema[i].name = name.clone();
                    plan.projection[i].alias = Some(name.clone());
                }
            }
            RelInput::kernel(plan, qualifier)
        }
    }
}
pub(crate) fn nodes(input: &RelInput, out: &mut Vec<PlanNode>) -> usize {
    match &input.kind {
        RelInputKind::Shared { binding, input } => {
            let parent = nodes(input, out);
            let id = out.len();
            out.push(PlanNode {
                id,
                label: "Shared CTE".into(),
                inputs: vec![parent],
                detail: format!("binding={binding}"),
            });
            id
        }
        RelInputKind::Kernel {
            plan, qualifier, ..
        } => {
            let offset = out.len();
            for node in &plan.nodes {
                let mut n = node.clone();
                n.id += offset;
                n.inputs = n.inputs.iter().map(|i| i + offset).collect();
                if n.inputs.is_empty() {
                    n.detail = format!("{}; qualifier={qualifier:?}", n.detail);
                }
                out.push(n);
            }
            out.last().expect("compiled kernel has nodes").id
        }
        RelInputKind::UnionAll { left, right } => {
            let l = nodes(left, out);
            let r = nodes(right, out);
            let id = out.len();
            out.push(PlanNode {
                id,
                label: "Union All".into(),
                inputs: vec![l, r],
                detail: "positional concatenation".into(),
            });
            id
        }
        RelInputKind::Join {
            left,
            right,
            kind,
            condition,
        } => {
            let l = nodes(left, out);
            let r = nodes(right, out);
            let id = out.len();
            out.push(PlanNode {
                id,
                label: "Join".into(),
                inputs: vec![l, r],
                detail: format!("{kind:?}; ON {condition:?}"),
            });
            id
        }
    }
}

fn references(exprs: impl Iterator<Item = Expr>) -> std::collections::BTreeSet<usize> {
    let mut refs = std::collections::BTreeSet::new();
    for expr in exprs {
        expr.visit(&mut |e| {
            if let Expr::InputRef(i) = e {
                refs.insert(*i);
            }
        });
    }
    refs
}
fn remap_plan(plan: &mut PhysicalPlan, map: &[Option<usize>]) -> Result<()> {
    let mut lookup = |i: usize| {
        map.get(i)
            .copied()
            .flatten()
            .map(Expr::InputRef)
            .ok_or_else(|| Error::validation("required input column was pruned"))
    };
    for p in &mut plan.projection {
        p.expr = p.expr.rewrite_inputs(&mut lookup)?;
    }
    plan.filter = plan
        .filter
        .as_ref()
        .map(|e| e.rewrite_inputs(&mut lookup))
        .transpose()?;
    plan.having = plan
        .having
        .as_ref()
        .map(|e| e.rewrite_inputs(&mut lookup))
        .transpose()?;
    plan.group_by = plan
        .group_by
        .iter()
        .map(|e| e.rewrite_inputs(&mut lookup))
        .collect::<Result<_>>()?;
    if let Some(window) = &mut plan.window {
        window.time_index = map
            .get(window.time_index)
            .copied()
            .flatten()
            .ok_or_else(|| Error::validation("window time column was pruned"))?;
    }
    Ok(())
}
/// Prune only unobserved kernel outputs, preserving DISTINCT/order/limit
/// cardinality semantics. Predicate inputs remain available at each Join.
pub(crate) fn optimize(plan: &mut PhysicalPlan) -> Result<()> {
    optimize_with(plan, None)
}
fn optimize_with(plan: &mut PhysicalPlan, shared: Option<&SharedDemand>) -> Result<()> {
    let mut needed = references(
        plan.projection
            .iter()
            .map(|p| p.expr.clone())
            .chain(plan.filter.iter().cloned())
            .chain(plan.having.iter().cloned())
            .chain(plan.group_by.iter().cloned()),
    );
    if let Some(w) = &plan.window {
        needed.insert(w.time_index);
    }
    if let SourcePlan::Relational(input) = &plan.source {
        let width = input.schema.len();
        let raw_needed = needed.into_iter().filter(|i| *i < width).collect();
        let (input, mut map) = prune(input, &raw_needed, shared)?;
        let suffix = if plan.window.is_some() {
            plan.input_schema[width..].to_vec()
        } else {
            vec![]
        };
        for i in 0..suffix.len() {
            map.push(Some(input.schema.len() + i));
        }
        plan.input_schema = input.schema.iter().cloned().chain(suffix).collect();
        remap_plan(plan, &map)?;
        plan.source = SourcePlan::Relational(Box::new(input));
    } else if let SourcePlan::Table(table) = &mut plan.source {
        // Watermark generation is a stream control side channel even when a
        // projection materializes/drops the corresponding timestamp value.
        if plan.mode == ExecutionMode::Streaming
            && let Some(w) = &table.watermark
            && let Some(i) = table
                .schema
                .iter()
                .position(|f| f.name.eq_ignore_ascii_case(&w.column))
        {
            needed.insert(i);
        }
        let old_width = table.schema.len();
        let mut pending = needed.iter().copied().collect::<Vec<_>>();
        while let Some(i) = pending.pop() {
            if let Some(expr) = table.schema.get(i).and_then(|f| f.computed.as_ref()) {
                for dep in ComputedColumns::referenced(expr, &table.schema)? {
                    if needed.insert(dep) {
                        pending.push(dep);
                    }
                }
            }
        }
        let kept = (0..old_width)
            .filter(|i| table.schema[*i].computed.is_none() || needed.contains(i))
            .collect::<Vec<_>>();
        let mut map = vec![None; plan.input_schema.len()];
        for (new, old) in kept.iter().enumerate() {
            map[*old] = Some(new);
        }
        for (old, slot) in map.iter_mut().enumerate().skip(old_width) {
            *slot = Some(kept.len() + old - old_width);
        }
        table.schema = kept
            .iter()
            .map(|i| {
                let mut f = table.schema[*i].clone();
                if let Some(e) = &f.computed {
                    f.computed = Some(e.rewrite_inputs(&mut |index| {
                        map.get(index)
                            .copied()
                            .flatten()
                            .map(Expr::InputRef)
                            .ok_or_else(|| Error::validation("computed dependency was pruned"))
                    })?);
                }
                Ok(f)
            })
            .collect::<Result<_>>()?;
        if table.watermark.as_ref().is_some_and(|w| {
            !table
                .schema
                .iter()
                .any(|f| f.name.eq_ignore_ascii_case(&w.column))
        }) {
            table.watermark = None;
        }
        plan.input_schema = kept
            .iter()
            .map(|i| plan.input_schema[*i].clone())
            .chain(plan.input_schema[old_width..].iter().cloned())
            .collect();
        remap_plan(plan, &map)?;
    }
    plan.nodes = crate::plan_nodes(plan);
    Ok(())
}
fn prune(
    input: &RelInput,
    needed: &std::collections::BTreeSet<usize>,
    shared: Option<&SharedDemand>,
) -> Result<(RelInput, Vec<Option<usize>>)> {
    if needed.iter().any(|i| *i >= input.schema.len()) {
        return Err(Error::validation(
            "relational column demand is out of range",
        ));
    }
    match &input.kind {
        RelInputKind::Shared {
            binding,
            input: producer,
        } => {
            if let Some(demand) = shared {
                let required = demand
                    .get(binding)
                    .ok_or_else(|| Error::validation("missing shared demand"))?;
                let (producer, map) = prune(producer, required, shared)?;
                Ok((RelInput::shared(*binding, producer)?, map))
            } else {
                Ok((input.clone(), (0..input.schema.len()).map(Some).collect()))
            }
        }
        RelInputKind::UnionAll { left, right } => {
            let (left, map) = prune(left, needed, shared)?;
            let (right, _) = prune(right, needed, shared)?;
            Ok((RelInput::union_all(left, right)?, map))
        }
        RelInputKind::Kernel {
            plan,
            qualifier,
            columns,
        } => {
            let selected = needed.iter().map(|i| columns[*i]).collect::<Vec<_>>();
            let mut plan = plan.as_ref().clone();
            let safe = !(plan.mode == ExecutionMode::Streaming && plan.aggregate)
                && !plan.distinct
                && plan.order_by.is_empty()
                && plan.limit.is_none();
            let columns = if safe {
                plan.projection = selected
                    .iter()
                    .map(|i| plan.projection[*i].clone())
                    .collect();
                plan.output_schema = selected
                    .iter()
                    .map(|i| plan.output_schema[*i].clone())
                    .collect();
                (0..selected.len()).collect()
            } else {
                selected
            };
            optimize_with(&mut plan, shared)?;
            let next = RelInput::projected_kernel(plan, qualifier.clone(), columns)?;
            let mut map = vec![None; input.schema.len()];
            for (new, old) in needed.iter().enumerate() {
                map[*old] = Some(new);
            }
            Ok((next, map))
        }
        RelInputKind::Join {
            left,
            right,
            kind,
            condition,
        } => {
            let mut required = needed.clone();
            if let Some(e) = condition {
                required.extend(references(std::iter::once(e.clone())));
            }
            let width = left.schema.len();
            let l = required.iter().filter(|i| **i < width).copied().collect();
            let r = required
                .iter()
                .filter(|i| **i >= width)
                .map(|i| i - width)
                .collect();
            let (left, lmap) = prune(left, &l, shared)?;
            let (right, rmap) = prune(right, &r, shared)?;
            let mut map = lmap;
            map.extend(rmap.iter().map(|i| i.map(|i| i + left.schema.len())));
            let condition = condition
                .as_ref()
                .map(|e| {
                    e.rewrite_inputs(&mut |i| {
                        map.get(i)
                            .copied()
                            .flatten()
                            .map(Expr::InputRef)
                            .ok_or_else(|| Error::validation("JOIN predicate column was pruned"))
                    })
                })
                .transpose()?;
            Ok((RelInput::join(left, right, *kind, condition)?, map))
        }
    }
}

type SharedDemand = std::collections::BTreeMap<u32, std::collections::BTreeSet<usize>>;
/// All consumers contribute column demand before any shared producer is pruned.
pub(crate) fn optimize_shared(plan: &mut PhysicalPlan) -> Result<()> {
    fn needed(
        p: &PhysicalPlan,
        outputs: Option<&std::collections::BTreeSet<usize>>,
    ) -> std::collections::BTreeSet<usize> {
        let safe = !p.distinct && p.order_by.is_empty() && p.limit.is_none();
        let mut set = references(
            p.projection
                .iter()
                .enumerate()
                .filter(|(i, _)| !safe || outputs.is_none_or(|o| o.contains(i)))
                .map(|(_, p)| p.expr.clone())
                .chain(p.filter.iter().cloned())
                .chain(p.having.iter().cloned())
                .chain(p.group_by.iter().cloned()),
        );
        if let Some(w) = &p.window {
            set.insert(w.time_index);
        }
        set
    }
    fn collect_plan(
        p: &PhysicalPlan,
        outputs: Option<&std::collections::BTreeSet<usize>>,
        d: &mut SharedDemand,
    ) -> Result<()> {
        if let SourcePlan::Relational(input) = &p.source {
            let wanted = needed(p, outputs)
                .into_iter()
                .filter(|i| *i < input.schema.len())
                .collect();
            collect(input, &wanted, d)?;
        }
        Ok(())
    }
    fn collect(
        n: &RelInput,
        wanted: &std::collections::BTreeSet<usize>,
        d: &mut SharedDemand,
    ) -> Result<()> {
        match &n.kind {
            RelInputKind::Shared { binding, input } => {
                let new = !d.contains_key(binding);
                let before = d.get(binding).map_or(0, |v| v.len());
                d.entry(*binding).or_default().extend(wanted);
                if new || d[binding].len() != before {
                    let all = d[binding].clone();
                    collect(input, &all, d)?;
                }
            }
            RelInputKind::Kernel { plan, columns, .. } => {
                let outputs = wanted
                    .iter()
                    .map(|i| {
                        columns
                            .get(*i)
                            .copied()
                            .ok_or_else(|| Error::validation("shared demand column out of range"))
                    })
                    .collect::<Result<_>>()?;
                collect_plan(plan, Some(&outputs), d)?;
            }
            RelInputKind::UnionAll { left, right } => {
                collect(left, wanted, d)?;
                collect(right, wanted, d)?;
            }
            RelInputKind::Join {
                left,
                right,
                condition,
                ..
            } => {
                let mut wanted = wanted.clone();
                if let Some(e) = condition {
                    wanted.extend(references(std::iter::once(e.clone())));
                }
                collect(
                    left,
                    &wanted
                        .iter()
                        .copied()
                        .filter(|i| *i < left.schema.len())
                        .collect(),
                    d,
                )?;
                collect(
                    right,
                    &wanted
                        .iter()
                        .copied()
                        .filter(|i| *i >= left.schema.len())
                        .map(|i| i - left.schema.len())
                        .collect(),
                    d,
                )?;
            }
        }
        Ok(())
    }
    let mut demand = SharedDemand::new();
    collect_plan(plan, None, &mut demand)?;
    optimize_with(plan, Some(&demand))?;
    fn uses(n: &RelInput, out: &mut std::collections::BTreeMap<u32, usize>) {
        match &n.kind {
            RelInputKind::Shared { binding, input } => {
                let count = out.entry(*binding).or_default();
                *count += 1;
                if *count == 1 {
                    uses(input, out);
                }
            }
            RelInputKind::Kernel { plan, .. } => {
                if let SourcePlan::Relational(c) = &plan.source {
                    uses(c, out)
                }
            }
            RelInputKind::UnionAll { left, right } | RelInputKind::Join { left, right, .. } => {
                uses(left, out);
                uses(right, out);
            }
        }
    }
    fn collapse(n: &mut RelInput, counts: &std::collections::BTreeMap<u32, usize>) {
        match &mut n.kind {
            RelInputKind::Shared { binding, input } => {
                collapse(input, counts);
                if counts[binding] == 1 {
                    *n = input.as_ref().clone();
                }
            }
            RelInputKind::Kernel { plan, .. } => {
                if let SourcePlan::Relational(c) = &mut plan.source {
                    collapse(c, counts);
                    plan.nodes = crate::plan_nodes(plan);
                }
            }
            RelInputKind::UnionAll { left, right } | RelInputKind::Join { left, right, .. } => {
                collapse(left, counts);
                collapse(right, counts);
            }
        }
    }
    if let SourcePlan::Relational(input) = &mut plan.source {
        let mut counts = std::collections::BTreeMap::new();
        uses(input, &mut counts);
        collapse(input, &counts);
        input.validate()?;
    }
    port_nullability(plan);
    plan.nodes = crate::plan_nodes(plan);
    Ok(())
}
