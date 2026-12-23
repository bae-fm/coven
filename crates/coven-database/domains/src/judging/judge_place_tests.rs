/// `StepIndex::place` over the steps the merge model's operations on one
/// parent key record finds what the model's `place` does, and
/// `StepIndex::resolve` and `StepIndex::net_parent`, given the rows those
/// operations changed at no step, what its `named` and `namedNet` do
/// (`Place.place_settles`, `Place.recorded_sound`, `Place.net_sound`).
mod model {
    use crate::judging::judge::{Indexed, IndexedRow, Place, StepIndex};
    use coven_database_base::lean_test_utils::run_lean;
    use coven_format::write::Half;
    use coven_foundation::id_source::CircleId;
    use coven_merge::{Audience, Parent, RowId};
    use serde_json::{json, Value as Json};

    /// A fixed sequence of numbers below a bound.
    struct Numbers(u64);

    impl Numbers {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 33) % bound
        }
    }

    fn row(audience: u64) -> RowId {
        RowId {
            table: "tracks".into(),
            key: vec![1],
            audience: match audience {
                0 => Audience::Store,
                circle => Audience::Circle(CircleId(uuid::Uuid::from_u128(circle.into()))),
            },
        }
    }

    /// Writes of up to five operations on the key, from each kind of view.
    fn cases() -> Vec<Json> {
        let mut numbers = Numbers(7);
        (0..4000)
            .map(|_| {
                let start = match numbers.below(4) {
                    0 => Json::Null,
                    audience => json!([audience - 1, 1]),
                };
                let length = numbers.below(6);
                let ops: Vec<Json> = (0..length)
                    .map(|_| {
                        let (audience, inc) = (numbers.below(3), 2 * numbers.below(3) + 1);
                        match numbers.below(8) {
                            0 => json!({"op": "insert", "aud": audience, "inc": inc}),
                            1 => json!({"op": "update"}),
                            2 => json!({"op": "delete"}),
                            3 => json!({"op": "move", "aud": audience, "inc": inc}),
                            4 => json!({"op": "unstepped", "to": [audience, inc]}),
                            5 => json!({"op": "unstepped", "to": null}),
                            6 => json!({"op": "aside", "aud": audience}),
                            _ => json!({"op": "other"}),
                        }
                    })
                    .collect();
                // The generation the write's record of each audience's row
                // leaves it at.
                let ends: Vec<Json> =
                    (0..3).map(|audience| json!([audience, 2 * numbers.below(3) + 1])).collect();
                json!({"start": start, "ops": ops, "at": numbers.below(length + 1), "ends": ends})
            })
            .collect()
    }

    /// The index of a write whose steps on the key are `steps`, whose
    /// records leave each audience's row where the case's `ends` says, and
    /// that changed the rows of the `marked` audiences at no step.
    fn index(case: &Json, steps: &Json, marked: &Json) -> StepIndex {
        fn entry<'a>(index: &'a mut StepIndex, case: &Json, audience: u64) -> &'a mut IndexedRow {
            let ends = &case["ends"].as_array().unwrap().iter().find(|end| end[0] == audience);
            index.rows.entry(row(audience)).or_insert(IndexedRow {
                steps: Vec::new(),
                ends: ends.unwrap()[1].as_u64().unwrap(),
            })
        }
        let mut index = StepIndex::default();
        for step in steps.as_array().unwrap() {
            let inc = step["inc"].as_u64().unwrap();
            let delete = step["delete"].as_bool().unwrap();
            entry(&mut index, case, step["aud"].as_u64().unwrap()).steps.push(Indexed {
                sequence: step["seq"].as_u64().unwrap().try_into().unwrap(),
                delete,
                half: if step["move"].as_bool().unwrap() { Half::Move } else { Half::Whole },
                generation: inc,
                after: if delete { inc + 1 } else { inc },
            });
        }
        for audience in marked.as_array().unwrap() {
            let audience = audience.as_u64().unwrap();
            entry(&mut index, case, audience);
            index.unstepped.insert(row(audience));
        }
        index
    }

    fn audience(row: &RowId) -> u64 {
        match &row.audience {
            Audience::Store => 0,
            Audience::Circle(circle) => circle.0.as_u128() as u64,
        }
    }

    fn found(place: Place<'_>) -> Json {
        match place {
            Place::Untouched => json!({"kind": "untouched"}),
            Place::Unplaced => json!({"kind": "unplaced"}),
            Place::Last(row, step) => json!({
                "kind": "last",
                "seq": step.sequence,
                "aud": audience(row),
                "delete": step.delete,
                "move": step.half == Half::Move,
                "inc": if step.delete { step.generation } else { step.after },
            }),
        }
    }

    fn parent(parent: &Option<Parent>) -> Json {
        parent
            .as_ref()
            .map_or(Json::Null, |parent| json!([audience(&parent.row), parent.generation]))
    }

    fn resolved(resolved: Option<Option<Parent>>) -> Json {
        match resolved {
            None => json!({"kind": "refused"}),
            Some(named) => json!({"kind": "parent", "parent": parent(&named)}),
        }
    }

    /// The parent a reference of a row in audience 1 records, left as it
    /// was, before `at`, and the one its row change names, given the parent
    /// its setter recorded.
    fn named(index: &StepIndex, at: u32, setter: Option<&Parent>) -> (Json, Json) {
        let child = row(1).audience;
        let place = index.place("tracks", &[1], at);
        let named = index.resolve("tracks", &[1], place, &child, setter, |_, last| last.after);
        let net = index.net_parent("tracks", &[1], &child, setter);
        (resolved(named), resolved(net))
    }

    #[test]
    #[ignore = "requires COVEN_MERGE_LEAN; lean_differential_test supplies the merge runner"]
    fn places_match_the_model() {
        let runner = std::env::var_os("COVEN_MERGE_LEAN").expect("built mergeRunner");
        let cases = cases();
        let lean = run_lean(&runner, &json!({"mode": "place", "cases": cases}));
        let mut kinds = std::collections::BTreeMap::<String, usize>::new();
        let mut nets = std::collections::BTreeMap::<String, usize>::new();
        let (mut moves, mut readded) = (0, 0);
        for (case, lean) in cases.iter().zip(lean.as_array().unwrap()) {
            if lean.is_null() {
                continue;
            }
            let at: u32 = case["at"].as_u64().unwrap().try_into().unwrap();
            let index = index(case, &lean["steps"], &lean["marked"]);
            let rust = found(index.place("tracks", &[1], at));
            assert_eq!(rust, lean["place"], "{case}");
            *kinds.entry(rust["kind"].as_str().unwrap().to_owned()).or_default() += 1;
            moves += usize::from(rust["move"] == true);
            let setter = match &lean["setter"] {
                Json::Null => None,
                setter => Some(Parent {
                    row: row(setter[0].as_u64().unwrap()),
                    generation: setter[1].as_u64().unwrap(),
                }),
            };
            let (named, net) = named(&index, at, setter.as_ref());
            assert_eq!(named, lean["named"], "{case}");
            assert_eq!(net, lean["net"], "{case}");
            let marks = if lean["marked"].as_array().unwrap().is_empty() { "" } else { ":marked" };
            for resolved in [&named, &net] {
                let some = if resolved["parent"].is_null() { "none" } else { "parent" };
                let kind = match resolved["kind"].as_str().unwrap() {
                    "parent" => format!("{some}{marks}"),
                    refused => format!("{refused}{marks}"),
                };
                *nets.entry(kind).or_default() += 1;
            }
            // The row change names another incarnation than the key's last step made.
            let last = lean["steps"].as_array().unwrap().last();
            readded +=
                usize::from(last.is_some_and(|step| {
                    !net["parent"].is_null() && net["parent"][1] != step["inc"]
                }));
        }
        assert!(kinds.values().all(|count| *count >= 100) && kinds.len() == 2, "{kinds:?}");
        assert!(moves >= 50, "{moves} places on a move's half");
        // Parents and none, with and without rows changed at no step, and
        // refusals, which only such rows make for a reference left as it was.
        assert!(nets.values().all(|count| *count >= 100) && nets.len() == 5, "{nets:?}");
        assert!(readded >= 50, "{readded} row changes naming another incarnation");
    }
}
