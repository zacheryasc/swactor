use std::collections::BTreeSet;

use swactor_machine::model::{
    Allocation, Bytes, CoreId, CpuId, CreateRequest, HostCapacity, Offer, Phase,
    PlacementError as E, RootfsId, Topology, WorkspaceCapacity, WorkspacePoolId, place,
};

#[path = "model_cases/ownership.rs"]
mod ownership;
#[path = "protocol_contract.rs"]
mod protocol;

const PAGE: i128 = 4096;
const IMAGE: i128 = 64 * 1024 * 1024;
const MAX: i128 = i64::MAX as i128;

type Location = (Option<u32>, Option<u32>, u32);
type Group = (Location, &'static [u32]);

// Probe order is intentionally not topology order; core numbers can repeat across dies/packages.
const A: Group = ((Some(0), None, 7), &[700, 2]);
const B: Group = ((Some(0), Some(0), 7), &[99]);
const C: Group = ((Some(1), Some(4), 7), &[53, 9000, 211]);
const GROUPS: [Group; 3] = [C, B, A];

fn bytes(n: i128) -> Bytes {
    Bytes::new(n).unwrap()
}

fn request(cores: i128, ram: i128, workspace: i128) -> Result<CreateRequest, E> {
    CreateRequest::new(RootfsId("test-rootfs".into()), cores, ram, workspace)
}

fn core((location, siblings): Group) -> CoreId {
    CoreId::new(
        location.0,
        location.1,
        location.2,
        siblings.iter().copied().map(CpuId).collect(),
    )
    .unwrap()
}

fn pool() -> WorkspacePoolId {
    WorkspacePoolId {
        directory: "/fixture/pool".into(),
        filesystem_uuid: [4; 16],
        directory_inode: 21,
    }
}

fn cpus(groups: &[Group]) -> BTreeSet<u32> {
    groups
        .iter()
        .flat_map(|&(_, cpus)| cpus.iter().copied())
        .collect()
}

fn topology(
    groups: &[Group],
    reported: &BTreeSet<u32>,
    online: &BTreeSet<u32>,
    delegated: &BTreeSet<u32>,
) -> Result<Topology, E> {
    Topology::new(
        groups.iter().flat_map(|&group| {
            group
                .1
                .iter()
                .copied()
                .filter(|cpu| reported.contains(cpu))
                .map(move |cpu| (CpuId(cpu), core(group)))
        }),
        &online.iter().copied().map(CpuId).collect(),
        &delegated.iter().copied().map(CpuId).collect(),
    )
}

fn host(topology: Topology, ram: i128, admin: i128, filesystem: i128) -> HostCapacity {
    HostCapacity {
        topology,
        page_size: u32::try_from(PAGE).unwrap().try_into().unwrap(),
        ram_ceiling: bytes(ram),
        workspace: WorkspaceCapacity {
            pool: pool(),
            administrative_limit: bytes(admin),
            filesystem_ceiling: bytes(filesystem),
        },
    }
}

fn full_host(groups: &[Group], ram: i128, workspace: i128) -> HostCapacity {
    let all = cpus(groups);
    host(
        topology(groups, &all, &all, &all).unwrap(),
        ram,
        workspace,
        workspace,
    )
}

fn offer(groups: &[Group], ram: i128, workspace: i128) -> Offer {
    Offer::new(
        groups.iter().copied().map(core).collect(),
        bytes(ram),
        bytes(workspace),
        pool(),
    )
    .unwrap()
}

fn allocation_view(allocation: &Allocation) -> Vec<(Location, Vec<u32>)> {
    allocation
        .cores()
        .iter()
        .map(|group| {
            (
                group.location(),
                group.siblings().iter().map(|cpu| cpu.0).collect(),
            )
        })
        .collect()
}

#[test]
fn m01_numeric_boundaries_and_empty_offer() {
    for n in [
        i128::MIN,
        -1,
        0,
        9_007_199_254_740_993,
        MAX,
        MAX + 1,
        i128::MAX,
    ] {
        let expected = (0..=MAX).contains(&n).then_some(n);
        assert_eq!(Bytes::new(n).ok().map(|n| i128::from(n.get())), expected);
    }
    for (cores, ram, workspace, error) in [
        (0, PAGE, IMAGE, E::InvalidCoreCount),
        (-1, PAGE, IMAGE, E::InvalidCoreCount),
        (MAX + 1, PAGE, IMAGE, E::InvalidCoreCount),
        (1, 0, IMAGE, E::InvalidRam),
        (1, -PAGE, IMAGE, E::InvalidRam),
        (1, MAX + 1, IMAGE, E::InvalidRam),
        (1, PAGE, -4096, E::InvalidWorkspace),
        (1, PAGE, 0, E::InvalidWorkspace),
        (1, PAGE, IMAGE - 4096, E::InvalidWorkspace),
        (1, PAGE, IMAGE + 1, E::InvalidWorkspace),
        (1, PAGE, MAX + 1, E::InvalidWorkspace),
    ] {
        assert_eq!(
            request(cores, ram, workspace),
            Err(error),
            "{cores} {ram} {workspace}"
        );
    }

    let mut host = full_host(&[B], MAX, MAX);
    let offer = offer(&[B], MAX, MAX);
    let smallest = request(1, PAGE, IMAGE).unwrap();
    assert_eq!(
        place(&host, &Offer::empty(), &smallest, []),
        Err(E::InsufficientCores)
    );
    assert_eq!(
        place(&host, &offer, &request(MAX, PAGE, IMAGE).unwrap(), []),
        Err(E::InsufficientCores)
    );
    assert_eq!(
        place(&host, &offer, &request(1, MAX, IMAGE).unwrap(), []),
        Err(E::InvalidRam)
    );
    assert_eq!(request(1, PAGE, MAX), Err(E::InvalidWorkspace));

    host.page_size = 65_536.try_into().unwrap();
    assert_eq!(place(&host, &offer, &smallest, []), Err(E::InvalidRam));
    let largest = request(1, MAX & !65_535, MAX & !4095).unwrap();
    let allocation = place(&host, &offer, &largest, []).unwrap();
    assert_eq!(i128::from(allocation.ram().get()), MAX & !65_535);
    assert_eq!(i128::from(allocation.workspace().get()), MAX & !4095);
    assert_eq!(
        place(&host, &offer, &request(1, 65_536, IMAGE).unwrap(), [])
            .unwrap()
            .workspace()
            .get(),
        IMAGE as i64
    );
}

#[test]
fn m02_malformed_groups_are_not_admissible() {
    for siblings in [vec![], vec![CpuId(2), CpuId(2)]] {
        assert_eq!(
            CoreId::new(None, None, 7, siblings),
            Err(E::InvalidSiblings)
        );
    }
    let all = cpus(&GROUPS);
    for bad in [
        (A.0, &[2, 345][..]),   // a contradictory sibling set for the same location
        (C.0, &[700, 345][..]), // different locations claiming the same logical CPU
        A,
    ] {
        let reported = cpus(&[A, bad]);
        assert_eq!(
            topology(&[A, bad], &reported, &reported, &reported),
            Err(E::InvalidTopology)
        );
        assert_eq!(
            Offer::new(vec![core(A), core(bad)], bytes(PAGE), bytes(IMAGE), pool()),
            Err(E::InvalidOffer)
        );
    }
    let all = all.into_iter().map(CpuId).collect();
    assert_eq!(
        Topology::new(
            [(CpuId(700), core(A)), (CpuId(99), core((C.0, &[99, 2])))],
            &all,
            &all
        ),
        Err(E::InvalidTopology)
    );
    assert_eq!(
        Topology::new([(CpuId(700), core(B))], &all, &all),
        Err(E::InvalidTopology)
    );
}

#[test]
fn m02_equal_location_labels_sort_by_full_sibling_set() {
    let first = ((None, None, 3), &[710, 12][..]);
    let second = ((None, None, 3), &[110, 20][..]);
    let groups = [second, first];
    let host = full_host(&groups, 2 * PAGE, 2 * IMAGE);
    let offer = offer(&groups, 2 * PAGE, 2 * IMAGE);
    let allocation = place(&host, &offer, &request(2, 2 * PAGE, 2 * IMAGE).unwrap(), []).unwrap();
    assert_eq!(
        allocation_view(&allocation),
        vec![(first.0, vec![12, 710]), (second.0, vec![20, 110])]
    );
}

#[test]
fn m02_stale_group_and_pool_are_never_substituted() {
    let original = full_host(&GROUPS, 3 * PAGE, 3 * IMAGE);
    let original_offer = offer(&[A], 3 * PAGE, 3 * IMAGE);
    let request = request(1, PAGE, IMAGE).unwrap();
    let held = place(&original, &original_offer, &request, []).unwrap();
    assert_eq!(allocation_view(&held), vec![(A.0, vec![2, 700])]);

    let resized = (A.0, &[2, 810][..]);
    let mut changed = full_host(&[resized, B, C], 3 * PAGE, 3 * IMAGE);
    assert_eq!(
        place(&changed, &original_offer, &request, []),
        Err(E::InsufficientCores)
    );
    let changed_offer = offer(&[resized, B], 3 * PAGE, 3 * IMAGE);
    let next = place(
        &changed,
        &changed_offer,
        &request,
        [(Phase::Running, &held)],
    )
    .unwrap();
    assert_eq!(allocation_view(&next), vec![(B.0, vec![99])]);
    assert_eq!(allocation_view(&held), vec![(A.0, vec![2, 700])]);

    changed.workspace.pool.filesystem_uuid[0] ^= 1;
    assert_eq!(
        place(&changed, &changed_offer, &request, []),
        Err(E::WorkspacePoolMismatch)
    );
    let replacement_offer = Offer::new(
        vec![core(B)],
        bytes(3 * PAGE),
        bytes(3 * IMAGE),
        changed.workspace.pool.clone(),
    )
    .unwrap();
    assert_eq!(
        place(
            &changed,
            &replacement_offer,
            &request,
            [(Phase::ShuttingDown, &held)]
        ),
        Err(E::WorkspacePoolMismatch)
    );
}

#[test]
fn m03_exact_fit_and_one_unit_over_each_effective_budget() {
    let roomy_host = full_host(&GROUPS, 9 * PAGE, 9 * IMAGE);
    let pending = place(
        &roomy_host,
        &offer(&[A], PAGE, IMAGE),
        &request(1, PAGE, IMAGE).unwrap(),
        [],
    )
    .unwrap();
    let failed_cleanup = place(
        &roomy_host,
        &offer(&[B], 2 * PAGE, 2 * IMAGE),
        &request(1, 2 * PAGE, 2 * IMAGE).unwrap(),
        [],
    )
    .unwrap();
    let held = [
        (Phase::Pending, &pending),
        (Phase::ShuttingDown, &failed_cleanup),
    ];
    let all = cpus(&GROUPS);
    let topology = topology(&GROUPS, &all, &all, &all).unwrap();
    // First check the offer clamp, then the enforceable RAM and both workspace clamps.
    for (ram_offer, ram_ceiling, ws_offer, ws_admin, ws_fs) in
        [(5, 9, 4, 9, 9), (9, 5, 9, 4, 9), (9, 5, 9, 9, 4)]
    {
        let host = host(
            topology.clone(),
            ram_ceiling * PAGE,
            ws_admin * IMAGE,
            ws_fs * IMAGE,
        );
        let offer = offer(&GROUPS, ram_offer * PAGE, ws_offer * IMAGE);
        for (count, ram, workspace, error) in [
            (1, 2 * PAGE, IMAGE, None),
            (2, 2 * PAGE, IMAGE, Some(E::InsufficientCores)),
            (1, 3 * PAGE, IMAGE, Some(E::InsufficientRam)),
            (1, 2 * PAGE, IMAGE + 4096, Some(E::InsufficientWorkspace)),
        ] {
            let actual = place(
                &host,
                &offer,
                &request(count, ram, workspace).unwrap(),
                held,
            );
            match error {
                Some(error) => assert_eq!(actual, Err(error)),
                None => {
                    let allocation = actual.unwrap();
                    assert_eq!(
                        allocation_view(&allocation),
                        vec![(C.0, vec![53, 211, 9000])]
                    );
                    assert_eq!(i128::from(allocation.ram().get()), ram);
                    assert_eq!(i128::from(allocation.workspace().get()), workspace);
                    assert_eq!(allocation.pool(), &pool());
                }
            }
        }
    }
    let smallest = request(1, PAGE, IMAGE).unwrap();
    for (ram, ws, error) in [
        (0, 9 * IMAGE, E::InsufficientRam),
        (9 * PAGE, 0, E::InsufficientWorkspace),
    ] {
        let offer = offer(&GROUPS, ram, ws);
        assert_eq!(place(&roomy_host, &offer, &smallest, held), Err(error));
    }
}

#[test]
fn m03_checked_held_totals_and_corrupt_overlap() {
    let host = full_host(&GROUPS, MAX, MAX);
    let roomy = offer(&GROUPS, MAX, MAX);
    let smallest = request(1, PAGE, IMAGE).unwrap();
    let held = place(&host, &offer(&[A], MAX, MAX), &smallest, []).unwrap();
    assert_eq!(
        place(
            &host,
            &roomy,
            &smallest,
            [(Phase::Pending, &held), (Phase::Running, &held)]
        ),
        Err(E::OverlappingHeldCpus)
    );
    for (ram, ws) in [(MAX & !4095, IMAGE), (PAGE, MAX & !4095)] {
        let huge = place(
            &host,
            &offer(&[B], MAX, MAX),
            &request(1, ram, ws).unwrap(),
            [],
        )
        .unwrap();
        assert_eq!(
            place(
                &host,
                &roomy,
                &smallest,
                [(Phase::Pending, &held), (Phase::ShuttingDown, &huge)]
            ),
            Err(E::HeldBytesOverflow)
        );
        let allocation = place(
            &host,
            &roomy,
            &smallest,
            [(Phase::Pending, &held), (Phase::Terminated, &huge)],
        )
        .unwrap();
        assert_eq!(allocation_view(&allocation), vec![(B.0, vec![99])]);
    }
}

#[test]
fn m02_m03_small_snapshots_against_set_and_wide_integer_oracle() {
    let all = cpus(&GROUPS);
    let initial = full_host(&GROUPS, 3 * PAGE, 3 * IMAGE);
    let held = place(
        &initial,
        &offer(&[A], MAX, MAX),
        &request(1, PAGE, IMAGE).unwrap(),
        [],
    )
    .unwrap();

    // Each of three groups has four independent evidence states: complete,
    // missing a report, an offline sibling, or an undelegated sibling.
    for evidence in 0..64 {
        let (mut reported, mut online, mut delegated) = (all.clone(), all.clone(), all.clone());
        for (i, &(_, siblings)) in GROUPS.iter().enumerate() {
            match (evidence >> (2 * i)) & 3 {
                1 => reported.remove(&siblings[0]),
                2 => online.remove(&siblings[0]),
                3 => delegated.remove(&siblings[0]),
                _ => false,
            };
        }
        let host = host(
            topology(&GROUPS, &reported, &online, &delegated).unwrap(),
            3 * PAGE,
            3 * IMAGE,
            2 * IMAGE,
        );
        let available: BTreeSet<_> = reported
            .intersection(&online)
            .copied()
            .filter(|cpu| delegated.contains(cpu))
            .collect();
        for mask in 0..8 {
            let offered: Vec<_> = GROUPS
                .iter()
                .copied()
                .enumerate()
                .filter_map(|(i, group)| (mask & (1 << i) != 0).then_some(group))
                .collect();
            let offer = offer(&offered, 2 * PAGE, 3 * IMAGE);
            for (phase, charged) in [
                (Phase::Pending, true),
                (Phase::Running, true),
                (Phase::ShuttingDown, true),
                (Phase::Terminated, false),
            ] {
                let charged_cpus = if charged { cpus(&[A]) } else { BTreeSet::new() };
                let mut candidates: Vec<_> = offered
                    .iter()
                    .filter_map(|&(location, siblings)| {
                        let siblings: BTreeSet<_> = siblings.iter().copied().collect();
                        if siblings.is_subset(&available) && siblings.is_disjoint(&charged_cpus) {
                            Some((location, siblings.into_iter().collect()))
                        } else {
                            None
                        }
                    })
                    .collect();
                candidates.sort_unstable();
                for count in 1..=3 {
                    for (ram, ws) in [(PAGE, IMAGE), (2 * PAGE, IMAGE), (PAGE, 2 * IMAGE)] {
                        let actual = place(
                            &host,
                            &offer,
                            &request(count as i128, ram, ws).unwrap(),
                            [(phase, &held)],
                        );
                        let expected = if count > candidates.len() {
                            Err(E::InsufficientCores)
                        } else if ram + i128::from(charged) * PAGE > 2 * PAGE {
                            Err(E::InsufficientRam)
                        } else if ws + i128::from(charged) * IMAGE > 2 * IMAGE {
                            Err(E::InsufficientWorkspace)
                        } else {
                            Ok(candidates[..count].to_vec())
                        };
                        assert_eq!(
                            actual.as_ref().map(allocation_view).map_err(|&err| err),
                            expected,
                            "evidence={evidence} mask={mask} phase={phase:?} count={count} ram={ram} workspace={ws}"
                        );
                        if let Ok(allocation) = actual {
                            assert_eq!(i128::from(allocation.ram().get()), ram);
                            assert_eq!(i128::from(allocation.workspace().get()), ws);
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn m08_m10_lifecycle_cannot_resurrect_or_release_on_partial_evidence() {
    use swactor_machine::model::lifecycle::{LifecycleEvent, transition_phase};

    for phase in [
        Phase::Pending,
        Phase::Running,
        Phase::ShuttingDown,
        Phase::Terminated,
    ] {
        let expected_stop = if phase == Phase::Terminated {
            Phase::Terminated
        } else {
            Phase::ShuttingDown
        };
        assert_eq!(transition_phase(phase, LifecycleEvent::Stop), expected_stop);
        for ready_verified in [false, true] {
            let expected = match (phase, ready_verified) {
                (Phase::Pending, true) => Phase::Running,
                (Phase::Pending, false) => Phase::ShuttingDown,
                _ => phase,
            };
            assert_eq!(
                transition_phase(phase, LifecycleEvent::SetupSettled { ready_verified }),
                expected
            );
            for creators_settled in [false, true] {
                for absence_verified in [false, true] {
                    let event = LifecycleEvent::CleanupSettled {
                        creators_settled,
                        absence_verified,
                    };
                    let expected =
                        if phase == Phase::ShuttingDown && creators_settled && absence_verified {
                            Phase::Terminated
                        } else {
                            phase
                        };
                    assert_eq!(transition_phase(phase, event), expected);
                }
            }
        }
    }
}
