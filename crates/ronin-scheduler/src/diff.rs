//! The `job plan` diff (SCH-006; scheduler plan Q55–Q60).
//!
//! Two jobs are compared in their wire form (JSON), so field names
//! are wire keys. The docs show the shape only by samples (the recorded
//! `plan-scale-up` fixture, the job API and `job plan` CLI docs); the
//! general rules below are **provisional** until a protocol doc pins them:
//!
//! - a scalar renders as text (strings as is, numbers in decimal, bools as
//!   `true`/`false`); a missing key, `null`, `""`, `[]` and `{}` are
//!   absent and render `""`. A field is `Added`, `Deleted` or `Edited`;
//!   unchanged fields are left out (Q55);
//! - a JSON object is an object named by its key, except `Meta` and `Env`,
//!   whose entries are fields `Meta[k]`; at the level of a job, group or
//!   task a list of scalars is an object with one field per element of the
//!   key's name, compared as sets; inside a nested object it flattens into
//!   fields `key[i]`; a list of objects gives one object per element,
//!   named in the singular, matched by equality (Q56);
//! - fields are sorted by name; objects by name, type, then JSON text;
//!   empty lists are `null` (Q57);
//! - [`job_diff`] leaves out `ID`, `TaskGroups` and
//!   [`REGISTRATION_FIELDS`] at the job, `Name` and `Tasks` in a group and
//!   `Name` in a task; groups and tasks are matched by name and always
//!   listed, unchanged ones as `None` (Q58);
//! - a group's `Count` forces create when it grows and destroy when it
//!   shrinks (nothing for an added or deleted group of 0); an added task
//!   forces create, a deleted one destroy, an edited one a create/destroy
//!   update (Q59);
//! - a group's `Updates` are its planned `DesiredTGUpdates`, non-zero and
//!   sorted by key (Q60).
//!
//! A registration makes this diff while its log entry is applied, on every
//! server and at each replay, so no list costs the square of its length
//! (request limits plan, Task 2). The wire form stays text, and only the level
//! that is compared is parsed: as `Value`s two jobs of 2 MB took 900 MB.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use indexmap::IndexMap;
use ronin_structs::{
    DesiredUpdates, DiffType, FieldDiff, Job, JobDiff, ObjectDiff, Task, TaskDiff, TaskGroup,
    TaskGroupDiff,
};
use serde::Serialize;
use serde_json::Value;
use serde_json::value::{RawValue, to_raw_value};

/// Diff type: only the new side has it.
pub const DIFF_ADDED: &str = "Added";
/// Diff type: only the old side has it.
pub const DIFF_DELETED: &str = "Deleted";
/// Diff type: both sides have it, and it differs.
pub const DIFF_EDITED: &str = "Edited";
/// Diff type: unchanged.
pub const DIFF_NONE: &str = "None";

/// The job fields registration sets itself, which a diff does not compare
/// (Q58): those registration fills in, and those other server calls set
/// (`VersionTag` by job tagging, `NomadTokenID`).
pub const REGISTRATION_FIELDS: &[&str] = &[
    "Version",
    "CreateIndex",
    "ModifyIndex",
    "JobModifyIndex",
    "Status",
    "StatusDescription",
    "Stable",
    "SubmitTime",
    "VersionTag",
    "NomadTokenID",
];

/// Annotation: the change places new allocations.
pub const FORCES_CREATE: &str = "forces create";
/// Annotation: the change stops allocations.
pub const FORCES_DESTROY: &str = "forces destroy";
/// Annotation: the change replaces allocations.
pub const FORCES_REPLACE: &str = "forces create/destroy update";

/// One `DesiredTGUpdates` count.
type Count = fn(&DesiredUpdates) -> u64;

/// `Updates` keys by `DesiredTGUpdates` count (Q60).
const UPDATE_KEYS: &[(&str, Count)] = &[
    ("canary", |u| u.canary),
    ("create", |u| u.place),
    ("create/destroy update", |u| u.destructive_update),
    ("destroy", |u| u.stop),
    ("ignore", |u| u.ignore),
    ("in-place update", |u| u.in_place_update),
    ("migrate", |u| u.migrate),
];

/// String maps whose entries are fields of their parent (Q56).
const FLAT_MAPS: &[&str] = &["Meta", "Env"];

/// The singular names of lists of objects whose plural is not `…s`.
const SINGULAR: &[(&str, &str)] = &[
    ("Affinities", "Affinity"),
    ("ScalingPolicies", "ScalingPolicy"),
];

/// The fields and objects in which `old` and `new` (a job, group or task;
/// `None` for an absent side) differ, leaving out `skip`.
#[must_use]
pub fn diff_fields<T: Serialize>(
    old: Option<&T>,
    new: Option<&T>,
    skip: &[&str],
) -> (Vec<FieldDiff>, Vec<ObjectDiff>) {
    walk(wire(old).as_deref(), wire(new).as_deref(), skip, true)
}

/// `Edited` when anything differs, otherwise `None`.
#[must_use]
pub fn diff_type(fields: &[FieldDiff], objects: &[ObjectDiff]) -> DiffType {
    if fields.is_empty() && objects.is_empty() {
        DIFF_NONE
    } else {
        DIFF_EDITED
    }
    .to_owned()
}

/// The diff of the stored job `old` (`None` when there is none) and `new`,
/// with each group's `Updates` from `updates` (the plan's
/// `DesiredTGUpdates`). See the module docs.
#[must_use]
pub fn job_diff(
    old: Option<&Job>,
    new: &Job,
    updates: Option<&IndexMap<String, Option<DesiredUpdates>>>,
) -> JobDiff {
    let mut skip = vec!["ID", "TaskGroups"];
    skip.extend(REGISTRATION_FIELDS);
    let (fields, objects) = diff_fields(old, Some(new), &skip);
    let groups: Vec<TaskGroupDiff> = by_name(
        old.and_then(|j| j.task_groups.as_deref()),
        new.task_groups.as_deref(),
        |g| &g.name,
    )
    .into_iter()
    .map(|(name, o, n)| {
        let planned = updates.and_then(|u| u.get(name)).and_then(Option::as_ref);
        group_diff(name, o, n, planned)
    })
    .collect();
    let groups_same = groups.iter().all(|g| g.r#type == DIFF_NONE);
    let r#type = match old {
        None => DIFF_ADDED.to_owned(),
        Some(_) if groups_same => diff_type(&fields, &objects),
        Some(_) => DIFF_EDITED.to_owned(),
    };
    JobDiff {
        r#type,
        id: new.id.clone(),
        fields: non_empty(fields),
        objects: non_empty(objects),
        task_groups: non_empty(groups),
    }
}

fn group_diff(
    name: &str,
    old: Option<&TaskGroup>,
    new: Option<&TaskGroup>,
    planned: Option<&DesiredUpdates>,
) -> TaskGroupDiff {
    let (mut fields, objects) = diff_fields(old, new, &["Name", "Tasks"]);
    for f in fields.iter_mut().filter(|f| f.name == "Count") {
        let count = |v: &str| v.parse::<i64>().unwrap_or(0);
        f.annotations = match count(&f.new).cmp(&count(&f.old)) {
            Ordering::Greater => Some(vec![FORCES_CREATE.to_owned()]),
            Ordering::Less => Some(vec![FORCES_DESTROY.to_owned()]),
            Ordering::Equal => None,
        };
    }
    let tasks: Vec<TaskDiff> = by_name(
        old.and_then(|g| g.tasks.as_deref()),
        new.and_then(|g| g.tasks.as_deref()),
        |t| &t.name,
    )
    .into_iter()
    .map(|(name, o, n)| task_diff(name, o, n))
    .collect();
    let mut r#type = side_type(old.is_some(), new.is_some(), &fields, &objects);
    if r#type == DIFF_NONE && tasks.iter().any(|t| t.r#type != DIFF_NONE) {
        DIFF_EDITED.clone_into(&mut r#type);
    }
    let updates: IndexMap<String, u64> = planned
        .map(|u| {
            UPDATE_KEYS
                .iter()
                .map(|(key, count)| ((*key).to_owned(), count(u)))
                .filter(|(_, n)| *n > 0)
                .collect()
        })
        .unwrap_or_default();
    TaskGroupDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: non_empty(objects),
        tasks: non_empty(tasks),
        updates: (!updates.is_empty()).then_some(updates),
    }
}

fn task_diff(name: &str, old: Option<&Task>, new: Option<&Task>) -> TaskDiff {
    let (fields, objects) = diff_fields(old, new, &["Name"]);
    let r#type = side_type(old.is_some(), new.is_some(), &fields, &objects);
    let forced = match r#type.as_str() {
        DIFF_ADDED => Some(FORCES_CREATE),
        DIFF_DELETED => Some(FORCES_DESTROY),
        DIFF_EDITED => Some(FORCES_REPLACE),
        _ => None,
    };
    TaskDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: non_empty(objects),
        annotations: forced.map(|f| vec![f.to_owned()]),
    }
}

/// The wire form of `v`.
fn wire<T: Serialize>(v: Option<&T>) -> Option<Box<RawValue>> {
    v.and_then(|v| to_raw_value(v).ok())
}

/// The items of `old` and `new` paired by name, sorted by name; of several with
/// one name, the first.
fn by_name<'a, T>(
    old: Option<&'a [T]>,
    new: Option<&'a [T]>,
    name: impl Fn(&'a T) -> &'a String,
) -> Vec<(&'a str, Option<&'a T>, Option<&'a T>)> {
    let (old, new) = (old.unwrap_or_default(), new.unwrap_or_default());
    let mut pairs = BTreeMap::<&str, (Option<&T>, Option<&T>)>::new();
    for x in old {
        pairs.entry(name(x)).or_default().0.get_or_insert(x);
    }
    for x in new {
        pairs.entry(name(x)).or_default().1.get_or_insert(x);
    }
    pairs.into_iter().map(|(n, (o, w))| (n, o, w)).collect()
}

/// `Added`, `Deleted` or the type of the contents.
fn side_type(old: bool, new: bool, fields: &[FieldDiff], objects: &[ObjectDiff]) -> DiffType {
    match (old, new) {
        (false, true) => DIFF_ADDED.to_owned(),
        (true, false) => DIFF_DELETED.to_owned(),
        _ => diff_type(fields, objects),
    }
}

/// What a value is, for the rules above.
enum Kind<'a> {
    Absent,
    Scalar(String),
    Object,
    Scalars(Vec<String>),
    Objects(Vec<&'a RawValue>),
}

/// `""` and `[]` need no case: they give no field either.
fn kind(v: Option<&RawValue>) -> Kind<'_> {
    let Some(v) = v else { return Kind::Absent };
    match v.get() {
        "null" | "{}" => Kind::Absent,
        text if text.starts_with('{') => Kind::Object,
        text if text.starts_with('[') => {
            let items: Vec<&RawValue> = serde_json::from_str(text).unwrap_or_default();
            if items.iter().any(|i| i.get().starts_with('{')) {
                Kind::Objects(items)
            } else {
                Kind::Scalars(items.into_iter().map(render).collect())
            }
        }
        _ => Kind::Scalar(render(v)),
    }
}

/// A scalar as text; anything else as compact JSON.
fn render(v: &RawValue) -> String {
    match v.get() {
        "null" => String::new(),
        text if text.starts_with(['[', '{']) => sorted(v).into_owned(),
        text => serde_json::from_str(text).unwrap_or_else(|_| text.to_owned()),
    }
}

/// The members of a JSON object; none for anything else.
fn members(v: Option<&RawValue>) -> BTreeMap<String, &RawValue> {
    v.and_then(|v| serde_json::from_str(v.get()).ok())
        .unwrap_or_default()
}

/// `v` with the members of each object in it sorted, so equal values have equal
/// text.
///
/// shortcut: one of more than 128 levels, which `serde_json` does not read, keeps
/// its order. A submitted job is sorted and has fewer; one restored from an archive
/// may show a change that is none. To lift it, sort without recursion.
fn sorted(v: &RawValue) -> Cow<'_, str> {
    let text = v.get();
    match serde_json::from_str::<Value>(text).map(|v| v.to_string()) {
        Ok(sorted) if sorted != text => Cow::Owned(sorted),
        _ => Cow::Borrowed(text),
    }
}

fn walk(
    old: Option<&RawValue>,
    new: Option<&RawValue>,
    skip: &[&str],
    top: bool,
) -> (Vec<FieldDiff>, Vec<ObjectDiff>) {
    let (old, new) = (members(old), members(new));
    let mut keys: Vec<&String> = old.keys().chain(new.keys()).collect();
    keys.sort();
    keys.dedup();
    let mut fields = Vec::new();
    let mut objects = Vec::new();
    for key in keys.into_iter().filter(|k| !skip.contains(&k.as_str())) {
        entry(
            key,
            old.get(key).copied(),
            new.get(key).copied(),
            top,
            &mut fields,
            &mut objects,
        );
    }
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    sort_objects(&mut objects);
    (fields, objects)
}

/// Adds what `key` contributes on both sides.
fn entry(
    key: &str,
    old: Option<&RawValue>,
    new: Option<&RawValue>,
    top: bool,
    fields: &mut Vec<FieldDiff>,
    objects: &mut Vec<ObjectDiff>,
) {
    if FLAT_MAPS.contains(&key) {
        let (o, n) = (members(old), members(new));
        let mut names: Vec<&String> = o.keys().chain(n.keys()).collect();
        names.sort();
        names.dedup();
        for k in names {
            let text = |v: Option<&&RawValue>| v.map(|v| render(v)).unwrap_or_default();
            fields.extend(field(
                &format!("{key}[{k}]"),
                &text(o.get(k)),
                &text(n.get(k)),
            ));
        }
        return;
    }
    match (kind(old), kind(new)) {
        (Kind::Absent, Kind::Absent) => {}
        (Kind::Scalar(o), Kind::Scalar(n)) => fields.extend(field(key, &o, &n)),
        (Kind::Absent, Kind::Scalar(n)) => fields.extend(field(key, "", &n)),
        (Kind::Scalar(o), Kind::Absent) => fields.extend(field(key, &o, "")),
        (o @ (Kind::Absent | Kind::Object), n @ (Kind::Absent | Kind::Object)) => {
            let present = |k: &Kind<'_>, v| matches!(k, Kind::Object).then_some(v).flatten();
            objects.extend(object(key, present(&o, old), present(&n, new)));
        }
        (o @ (Kind::Absent | Kind::Scalars(_)), n @ (Kind::Absent | Kind::Scalars(_))) => {
            let (o, n) = (scalars_of(o), scalars_of(n));
            if top {
                objects.extend(scalar_set(key, &o, &n));
            } else {
                for i in 0..o.len().max(n.len()) {
                    let at = |l: &[String]| l.get(i).cloned().unwrap_or_default();
                    fields.extend(field(&format!("{key}[{i}]"), &at(&o), &at(&n)));
                }
            }
        }
        (o @ (Kind::Absent | Kind::Objects(_)), n @ (Kind::Absent | Kind::Objects(_))) => {
            objects.extend(object_list(&singular(key), objects_of(&o), objects_of(&n)));
        }
        // The kinds differ: the old one goes, the new one comes.
        (_, _) => {
            entry(key, old, None, top, fields, objects);
            entry(key, None, new, top, fields, objects);
        }
    }
}

fn field(name: &str, old: &str, new: &str) -> Option<FieldDiff> {
    let kind = match (old.is_empty(), new.is_empty()) {
        _ if old == new => return None,
        (true, _) => DIFF_ADDED,
        (_, true) => DIFF_DELETED,
        _ => DIFF_EDITED,
    };
    Some(FieldDiff {
        r#type: kind.to_owned(),
        name: name.to_owned(),
        old: old.to_owned(),
        new: new.to_owned(),
        annotations: None,
    })
}

/// The object `name` of `old` and `new`; `None` when unchanged.
fn object(name: &str, old: Option<&RawValue>, new: Option<&RawValue>) -> Option<ObjectDiff> {
    let (fields, objects) = walk(old, new, &[], false);
    let r#type = side_type(old.is_some(), new.is_some(), &fields, &objects);
    (r#type != DIFF_NONE).then(|| ObjectDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: non_empty(objects),
    })
}

fn scalar_set(name: &str, old: &[String], new: &[String]) -> Option<ObjectDiff> {
    // Empty values are absent.
    let present =
        |l: &[String]| -> Vec<String> { l.iter().filter(|v| !v.is_empty()).cloned().collect() };
    let (old, new) = (present(old), present(new));
    let (in_old, in_new): (HashSet<&String>, HashSet<&String>) =
        (old.iter().collect(), new.iter().collect());
    let mut fields: Vec<FieldDiff> = new
        .iter()
        .filter(|v| !in_old.contains(v))
        .filter_map(|v| field(name, "", v))
        .chain(
            old.iter()
                .filter(|v| !in_new.contains(v))
                .filter_map(|v| field(name, v, "")),
        )
        .collect();
    fields.sort_by(|a, b| (&a.r#type, &a.old, &a.new).cmp(&(&b.r#type, &b.old, &b.new)));
    fields.dedup();
    let r#type = side_type(!old.is_empty(), !new.is_empty(), &fields, &[]);
    (r#type != DIFF_NONE).then(|| ObjectDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: None,
    })
}

/// One object per element only one side has; equal ones match one to one, the
/// first ones first.
fn object_list(name: &str, old: &[&RawValue], new: &[&RawValue]) -> Vec<ObjectDiff> {
    if old.is_empty() || new.is_empty() {
        // Nothing can match, and the sorting takes long.
        let old = old.iter().filter_map(|o| object(name, Some(o), None));
        let new = new.iter().filter_map(|n| object(name, None, Some(n)));
        return old.chain(new).collect();
    }
    // Of each value: how many of `new` have no match yet, and how many have.
    let mut counts = HashMap::<Cow<'_, str>, (usize, usize)>::new();
    for n in new {
        counts.entry(sorted(n)).or_default().0 += 1;
    }
    let mut out = Vec::new();
    for o in old {
        match counts.get_mut(&sorted(o)) {
            Some((free, matched)) if *free > 0 => {
                *free -= 1;
                *matched += 1;
            }
            _ => out.extend(object(name, Some(o), None)),
        }
    }
    for n in new {
        match counts.get_mut(&sorted(n)) {
            Some((_, matched)) if *matched > 0 => *matched -= 1,
            _ => out.extend(object(name, None, Some(n))),
        }
    }
    out
}

fn singular(key: &str) -> String {
    SINGULAR
        .iter()
        .find(|(plural, _)| *plural == key)
        .map_or_else(
            || key.strip_suffix('s').unwrap_or(key).to_owned(),
            |(_, one)| (*one).to_owned(),
        )
}

/// By name, then type, then JSON text, which is made once for each object that
/// shares its name and type.
fn sort_objects(objects: &mut [ObjectDiff]) {
    objects.sort_by(|a, b| (&a.name, &a.r#type).cmp(&(&b.name, &b.r#type)));
    for run in objects.chunk_by_mut(|a, b| (&a.name, &a.r#type) == (&b.name, &b.r#type)) {
        run.sort_by_cached_key(|o| serde_json::to_string(o).unwrap_or_default());
    }
}

fn scalars_of(k: Kind<'_>) -> Vec<String> {
    match k {
        Kind::Scalars(l) => l,
        _ => Vec::new(),
    }
}

fn objects_of<'a, 'v>(k: &'a Kind<'v>) -> &'a [&'v RawValue] {
    match k {
        Kind::Objects(l) => l,
        _ => &[],
    }
}

/// `v` without spare room, which is most of a list of one field.
fn non_empty<T>(mut v: Vec<T>) -> Option<Vec<T>> {
    v.shrink_to_fit();
    (!v.is_empty()).then_some(v)
}
