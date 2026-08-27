// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use risingwave_pb::plan_common::JoinType;

use super::prelude::{PlanRef, *};
use crate::optimizer::plan_node::LogicalJoin;
use crate::optimizer::plan_node::generic::Agg;

/// Deduplicate the non-output side of a semi or anti join.
///
/// Semi and anti joins depend only on whether a matching row exists. Repeated
/// rows on the non-output side therefore do not affect the result, but a
/// streaming hash join otherwise persists every repeated row. A retractable
/// aggregation maintains one row and a count per distinct tuple, emitting only
/// the first insert and last delete to the join.
pub struct DedupSemiAntiJoinRule {}

impl Rule<Logical> for DedupSemiAntiJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join: &LogicalJoin = plan.as_logical_join()?;
        let (left, right, on, join_type, output_indices) = join.clone().decompose();

        let dedup = |input: PlanRef| -> PlanRef {
            let all_columns = (0..input.schema().len()).collect::<Vec<_>>();
            Agg::new(vec![], all_columns.into_iter().collect(), input).into()
        };

        let (left, right) = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti if !right.schema().is_empty() => {
                (left, dedup(right))
            }
            JoinType::RightSemi | JoinType::RightAnti if !left.schema().is_empty() => {
                (dedup(left), right)
            }
            _ => return None,
        };

        Some(LogicalJoin::with_output_indices(left, right, join_type, on, output_indices).into())
    }
}

impl DedupSemiAntiJoinRule {
    pub fn create() -> BoxedRule {
        Box::new(DedupSemiAntiJoinRule {})
    }
}
