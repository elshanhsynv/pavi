//! Steps, undo and saved views (ADR 0031): the grid's view as a list of
//! steps each of which can be taken away, and a history of views to go back
//! and forth through.

use std::collections::VecDeque;

use parquet_reader::FilterExpr;

use crate::column_filter::{conjuncts, without_part};
use crate::session::GridView;

/// Views each tab's history keeps to go back to.
pub const MAX_UNDO_STEPS: usize = 50;
/// Column names a step's label lists before "and n more".
const NAMES_IN_LABEL: usize = 3;

/// One tab's views: the one shown, those before it and those undone.
#[derive(Debug, Default)]
pub struct ViewHistory {
    current: Option<GridView>,
    undo: VecDeque<GridView>,
    redo: Vec<GridView>,
    /// What the grid and its columns were when last looked at, so the view
    /// is worked out only after something changed.
    looked_at: Option<(u64, u64)>,
}

impl ViewHistory {
    /// Whether the grid changed since `key` was last seen; remembers it.
    pub fn changed(&mut self, key: (u64, u64)) -> bool {
        let changed = self.looked_at != Some(key);
        self.looked_at = Some(key);
        changed
    }

    /// Takes in the view shown now. A different one is a new step: the one
    /// before it can be gone back to, and nothing undone can be redone. A
    /// SQL result (`None`) is not a step.
    pub fn observe(&mut self, view: Option<GridView>) {
        let Some(view) = view else {
            return;
        };
        match self.current.replace(view) {
            Some(previous) if Some(&previous) != self.current.as_ref() => {
                self.undo.push_back(previous);
                if self.undo.len() > MAX_UNDO_STEPS {
                    self.undo.pop_front();
                }
                self.redo.clear();
            }
            _ => {}
        }
    }

    /// The view shown now, as last taken in.
    pub fn current(&self) -> Option<&GridView> {
        self.current.as_ref()
    }

    /// Steps back: the view to show, now the current one.
    pub fn undo(&mut self) -> Option<GridView> {
        let target = self.undo.pop_back()?;
        if let Some(current) = self.current.replace(target.clone()) {
            self.redo.push(current);
        }
        Some(target)
    }

    /// Steps forward again: the view to show, now the current one.
    pub fn redo(&mut self) -> Option<GridView> {
        let target = self.redo.pop()?;
        if let Some(current) = self.current.replace(target.clone()) {
            self.undo.push_back(current);
        }
        Some(target)
    }

    /// The view actually shown after an undo or redo, which can differ from
    /// the one asked for (a column the file no longer has); not a new step.
    pub fn settle(&mut self, view: Option<GridView>, key: (u64, u64)) {
        if view.is_some() {
            self.current = view;
        }
        self.looked_at = Some(key);
    }

    /// "the sort", for "Undo the sort": what undoing would take back.
    pub fn undo_label(&self) -> Option<String> {
        Some(change(self.undo.back()?, self.current.as_ref()?))
    }

    /// What redoing would bring back.
    pub fn redo_label(&self) -> Option<String> {
        Some(change(self.current.as_ref()?, self.redo.last()?))
    }
}

/// What changed from `before` to `after`, as words after "Undo" or "Redo".
pub fn change(before: &GridView, after: &GridView) -> String {
    let mut changes = Vec::new();
    if before.filter != after.filter {
        changes.push(match (before.filter.is_empty(), after.filter.is_empty()) {
            (_, true) => "removing the filter",
            (true, false) => "the filter",
            (false, false) => "the filter change",
        });
    }
    if before.sort != after.sort {
        changes.push(if after.sort.is_empty() {
            "removing the sort"
        } else {
            "the sort"
        });
    }
    if before.hidden != after.hidden {
        changes.push(if after.hidden.len() > before.hidden.len() {
            "hiding columns"
        } else {
            "showing columns"
        });
    }
    if before.order != after.order {
        changes.push("moving columns");
    }
    if before.pinned != after.pinned {
        changes.push(if after.pinned > before.pinned {
            "pinning columns"
        } else {
            "unpinning columns"
        });
    }
    if before.number_formats != after.number_formats {
        changes.push("the number format");
    }
    match changes.as_slice() {
        [one] => (*one).to_owned(),
        _ => "the view change".to_owned(),
    }
}

/// What a step takes away when it is removed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepKind {
    /// One part of the filter's top-level `AND`.
    FilterPart(usize),
    Sort,
    Hidden,
    Order,
    Pinned,
    NumberFormats,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Step {
    pub kind: StepKind,
    pub label: String,
}

/// The steps that make up `view`, in the order they act: the filter's parts,
/// the sort, then what is done to the columns.
pub fn steps(view: &GridView) -> Vec<Step> {
    let mut steps = Vec::new();
    if let Ok(filter) = FilterExpr::parse(&view.filter) {
        for (index, part) in conjuncts(&filter).iter().enumerate() {
            steps.push(Step {
                kind: StepKind::FilterPart(index),
                label: format!("Keep rows where {part}"),
            });
        }
    } else if !view.filter.trim().is_empty() {
        steps.push(Step {
            kind: StepKind::FilterPart(0),
            label: format!("Keep rows where {}", view.filter.trim()),
        });
    }
    if !view.sort.is_empty() {
        steps.push(Step {
            kind: StepKind::Sort,
            label: format!("Sort by {}", sort_keys(view)),
        });
    }
    if !view.hidden.is_empty() {
        steps.push(Step {
            kind: StepKind::Hidden,
            label: format!("Hide {}", names(&view.hidden)),
        });
    }
    if !view.order.is_empty() {
        steps.push(Step {
            kind: StepKind::Order,
            label: "Move columns".to_owned(),
        });
    }
    if view.pinned > 0 {
        steps.push(Step {
            kind: StepKind::Pinned,
            label: if view.pinned == 1 {
                "Pin the first column".to_owned()
            } else {
                format!("Pin the first {} columns", view.pinned)
            },
        });
    }
    if !view.number_formats.is_empty() {
        let columns = view.number_formats.keys().cloned().collect::<Vec<_>>();
        steps.push(Step {
            kind: StepKind::NumberFormats,
            label: format!("Format the numbers of {}", names(&columns)),
        });
    }
    steps
}

/// "A descending, then B": the sort's keys as people say them.
fn sort_keys(view: &GridView) -> String {
    view.sort
        .iter()
        .map(|key| {
            if key.descending {
                format!("{} descending", key.column)
            } else {
                key.column.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(", then ")
}

/// What a chip above the grid says while the step `kind` applies: the state
/// it leaves, where the Steps list says what was done.
pub fn chip_label(view: &GridView, kind: StepKind) -> String {
    match kind {
        StepKind::FilterPart(index) => FilterExpr::parse(&view.filter)
            .ok()
            .and_then(|filter| conjuncts(&filter).get(index).map(ToString::to_string))
            .unwrap_or_else(|| view.filter.trim().to_owned()),
        StepKind::Sort => format!("Sorted by {}", sort_keys(view)),
        StepKind::Hidden => format!("Hidden: {}", names(&view.hidden)),
        StepKind::Order => "Columns moved".to_owned(),
        StepKind::Pinned => {
            if view.pinned == 1 {
                "First column pinned".to_owned()
            } else {
                format!("First {} columns pinned", view.pinned)
            }
        }
        StepKind::NumberFormats => {
            let columns = view.number_formats.keys().cloned().collect::<Vec<_>>();
            format!("Number format: {}", names(&columns))
        }
    }
}

/// `view` with the step `kind` taken away.
pub fn without(view: &GridView, kind: StepKind) -> GridView {
    let mut view = view.clone();
    match kind {
        StepKind::FilterPart(index) => {
            view.filter = FilterExpr::parse(&view.filter)
                .ok()
                .and_then(|filter| without_part(&filter, index))
                .map(|filter| filter.to_string())
                .unwrap_or_default();
        }
        StepKind::Sort => view.sort.clear(),
        StepKind::Hidden => view.hidden.clear(),
        StepKind::Order => view.order.clear(),
        StepKind::Pinned => view.pinned = 0,
        StepKind::NumberFormats => view.number_formats.clear(),
    }
    view
}

/// "A, B, C and 2 more".
fn names(columns: &[String]) -> String {
    let shown = columns
        .iter()
        .take(NAMES_IN_LABEL)
        .cloned()
        .collect::<Vec<_>>();
    let more = columns.len().saturating_sub(NAMES_IN_LABEL);
    match (shown.as_slice(), more) {
        ([], _) => String::new(),
        ([one], 0) => one.clone(),
        (_, 0) => {
            let (last, rest) = shown
                .split_last()
                .map_or((String::new(), &[][..]), |(last, rest)| {
                    (last.clone(), rest)
                });
            format!("{} and {last}", rest.join(", "))
        }
        (_, more) => format!("{} and {more} more", shown.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{SavedNumberFormat, SavedSortKey};

    fn sorted(column: &str) -> GridView {
        GridView {
            sort: vec![SavedSortKey {
                column: column.to_owned(),
                descending: true,
            }],
            ..GridView::default()
        }
    }

    #[test]
    fn goes_back_and_forth_through_views() {
        let mut history = ViewHistory::default();
        assert_eq!(history.undo(), None);
        history.observe(Some(GridView::default()));
        history.observe(Some(GridView::default()));
        // A SQL result is not a step.
        history.observe(None);
        assert_eq!(history.undo_label(), None);
        history.observe(Some(sorted("a")));
        history.observe(Some(sorted("b")));
        assert_eq!(history.undo_label().as_deref(), Some("the sort"));
        assert_eq!(history.undo(), Some(sorted("a")));
        assert_eq!(history.undo(), Some(GridView::default()));
        assert_eq!(history.undo(), None);
        assert_eq!(history.redo_label().as_deref(), Some("the sort"));
        assert_eq!(history.redo(), Some(sorted("a")));
        // Something new drops what was undone.
        history.observe(Some(sorted("c")));
        assert_eq!(history.redo(), None);
        assert_eq!(history.current(), Some(&sorted("c")));
        assert_eq!(history.undo(), Some(sorted("a")));
    }

    #[test]
    fn keeps_a_bounded_history() {
        let mut history = ViewHistory::default();
        for index in 0..=MAX_UNDO_STEPS + 10 {
            history.observe(Some(sorted(&index.to_string())));
        }
        let mut undone = 0;
        while history.undo().is_some() {
            undone += 1;
        }
        assert_eq!(undone, MAX_UNDO_STEPS);
        assert!(history.changed((1, 1)));
        assert!(!history.changed((1, 1)));
        assert!(history.changed((1, 2)));
    }

    #[test]
    fn names_what_changed() {
        let plain = GridView::default();
        let filtered = GridView {
            filter: "a > 1".to_owned(),
            ..GridView::default()
        };
        assert_eq!(change(&plain, &filtered), "the filter");
        assert_eq!(change(&filtered, &plain), "removing the filter");
        let hidden = GridView {
            hidden: vec!["a".to_owned()],
            ..GridView::default()
        };
        assert_eq!(change(&plain, &hidden), "hiding columns");
        assert_eq!(change(&hidden, &plain), "showing columns");
        let both = GridView {
            pinned: 2,
            ..filtered.clone()
        };
        assert_eq!(change(&plain, &both), "the view change");
    }

    #[test]
    fn lists_steps_and_takes_each_away() {
        let mut formats = std::collections::BTreeMap::new();
        formats.insert(
            "price".to_owned(),
            SavedNumberFormat {
                decimals: Some(2),
                thousands: true,
            },
        );
        let view = GridView {
            filter: "price > 10 AND name starts with 'A'".to_owned(),
            sort: vec![
                SavedSortKey {
                    column: "price".to_owned(),
                    descending: true,
                },
                SavedSortKey {
                    column: "name".to_owned(),
                    descending: false,
                },
            ],
            order: vec!["name".to_owned(), "price".to_owned(), "id".to_owned()],
            hidden: ["a", "b", "c", "d", "e"].map(str::to_owned).to_vec(),
            pinned: 1,
            number_formats: formats,
        };
        let chips = steps(&view)
            .into_iter()
            .map(|step| chip_label(&view, step.kind))
            .collect::<Vec<_>>();
        assert_eq!(
            chips,
            [
                "price > 10",
                "name starts with A",
                "Sorted by price descending, then name",
                "Hidden: a, b, c and 2 more",
                "Columns moved",
                "First column pinned",
                "Number format: price",
            ]
        );
        let labels = steps(&view)
            .into_iter()
            .map(|step| step.label)
            .collect::<Vec<_>>();
        assert_eq!(
            labels,
            [
                "Keep rows where price > 10",
                "Keep rows where name starts with A",
                "Sort by price descending, then name",
                "Hide a, b, c and 2 more",
                "Move columns",
                "Pin the first column",
                "Format the numbers of price",
            ]
        );
        assert_eq!(
            without(&view, StepKind::FilterPart(0)).filter,
            "name starts with A"
        );
        let unfiltered = without(
            &without(&view, StepKind::FilterPart(1)),
            StepKind::FilterPart(0),
        );
        assert_eq!(unfiltered.filter, "");
        let mut plain = view.clone();
        for kind in [
            StepKind::FilterPart(0),
            StepKind::FilterPart(0),
            StepKind::Sort,
            StepKind::Hidden,
            StepKind::Order,
            StepKind::Pinned,
            StepKind::NumberFormats,
        ] {
            plain = without(&plain, kind);
        }
        assert!(plain.is_plain());
        assert!(steps(&plain).is_empty());
        assert_eq!(names(&["a".to_owned(), "b".to_owned()]), "a and b");
        assert_eq!(names(&["a".to_owned()]), "a");
    }
}
