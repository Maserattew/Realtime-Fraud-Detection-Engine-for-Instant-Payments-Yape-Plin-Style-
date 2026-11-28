from datetime import UTC, datetime, timedelta

import pytest

from src.schemas import TransactionEvent
from src.simulator import FRAUD_PATTERNS, SyntheticTransactionGenerator

START_TIME = datetime(2026, 11, 27, 17, 0, tzinfo=UTC)


def test_generator_is_reproducible_for_same_seed_and_start_time() -> None:
    first = SyntheticTransactionGenerator(seed=10, start_time=START_TIME).generate(
        25, fraud_rate=0, include_perturbations=False
    )
    second = SyntheticTransactionGenerator(seed=10, start_time=START_TIME).generate(
        25, fraud_rate=0, include_perturbations=False
    )

    assert [sample.event.model_dump(mode="json") for sample in first] == [
        sample.event.model_dump(mode="json") for sample in second
    ]


def test_generator_creates_valid_normal_events_without_leaking_labels() -> None:
    samples = SyntheticTransactionGenerator(start_time=START_TIME).generate(
        20, fraud_rate=0, include_perturbations=False
    )

    assert len(samples) == 20
    assert all(not sample.is_fraud and sample.fraud_pattern is None for sample in samples)
    assert all(isinstance(sample.event, TransactionEvent) for sample in samples)
    assert all(sample.event.currency == "PEN" for sample in samples)
    assert all(
        "fraud_pattern" not in sample.event.model_dump()
        and "is_fraud" not in sample.event.model_dump()
        for sample in samples
    )


def test_synthetic_population_has_configured_user_and_merchant_profiles() -> None:
    generator = SyntheticTransactionGenerator(seed=11, start_time=START_TIME)

    assert generator.accounts
    assert generator.merchants
    assert all(
        account["account_age_days"] > 0
        and account["daily_limit_pen"] > 0
        and account["spending_profile"] in {"low", "medium", "high"}
        and account["device_id"]
        for account in generator.accounts
    )
    assert all(merchant["display_name"] and merchant["location"] for merchant in generator.merchants)


def test_fraud_scenarios_use_accounts_separate_from_normal_traffic() -> None:
    generator = SyntheticTransactionGenerator(seed=11, start_time=START_TIME)

    first_scenario = generator.generate_fraud_scenario("MULE_ACCOUNT")
    second_scenario = generator.generate_fraud_scenario("SMURFING")
    normal = generator.generate(20, fraud_rate=0, include_perturbations=False)

    identities = {
        event_id
        for sample in first_scenario + second_scenario
        for event_id in (sample.event.sender_id, sample.event.receiver_id)
    }
    normal_identities = {
        event_id
        for sample in normal
        for event_id in (sample.event.sender_id, sample.event.receiver_id)
    }
    assert identities.isdisjoint(normal_identities)
    assert not {sample.event.sender_id for sample in first_scenario}.intersection(
        sample.event.sender_id for sample in second_scenario
    )


@pytest.mark.parametrize("pattern", FRAUD_PATTERNS)
def test_each_fraud_scenario_is_labeled_and_has_valid_events(pattern: str) -> None:
    generator = SyntheticTransactionGenerator(seed=3, start_time=START_TIME)

    samples = generator.generate_fraud_scenario(pattern)

    assert samples
    assert any(sample.is_fraud for sample in samples)
    assert all(sample.fraud_pattern == pattern for sample in samples)
    assert all(isinstance(sample.event, TransactionEvent) for sample in samples)


def test_impossible_travel_scenario_has_distant_events_eight_minutes_apart() -> None:
    generator = SyntheticTransactionGenerator(seed=3, start_time=START_TIME)

    samples = generator.generate_fraud_scenario("IMPOSSIBLE_TRAVEL")

    assert len(samples) == 2
    assert [sample.is_fraud for sample in samples] == [False, True]
    assert (
        samples[1].event.timestamp_utc - samples[0].event.timestamp_utc
        == timedelta(minutes=8)
    )
    assert (samples[0].event.lat, samples[0].event.lon) != (
        samples[1].event.lat,
        samples[1].event.lon,
    )


def test_smurfing_is_a_rapid_series_of_small_transfers_from_one_sender() -> None:
    samples = SyntheticTransactionGenerator(seed=3).generate_fraud_scenario("SMURFING")

    assert len(samples) == 10
    assert len({sample.event.sender_id for sample in samples}) == 1
    assert len({sample.event.receiver_id for sample in samples}) == len(samples)
    assert all(sample.event.amount_pen < 20 for sample in samples)
    assert [sample.is_fraud for sample in samples] == [False] * 9 + [True]


def test_mule_scenario_has_multiple_deposits_followed_by_a_transfer() -> None:
    samples = SyntheticTransactionGenerator(seed=3).generate_fraud_scenario("MULE_ACCOUNT")
    mule_id = samples[0].event.receiver_id

    assert sum(sample.event.receiver_id == mule_id for sample in samples) == 6
    assert any(sample.event.sender_id == mule_id for sample in samples)
    assert [sample.is_fraud for sample in samples] == [
        False,
        False,
        False,
        False,
        False,
        True,
        True,
    ]


def test_account_takeover_uses_new_device_and_unusually_large_amount() -> None:
    samples = SyntheticTransactionGenerator(seed=3).generate_fraud_scenario(
        "ACCOUNT_TAKEOVER"
    )

    assert len(samples) == 1
    assert samples[0].event.device_id.startswith("new-device-")
    assert samples[0].event.amount_pen >= 4500


def test_graph_rebound_is_a_short_cycle() -> None:
    samples = SyntheticTransactionGenerator(seed=3).generate_fraud_scenario(
        "GRAPH_REBOUND"
    )
    edges = [(sample.event.sender_id, sample.event.receiver_id) for sample in samples]

    assert len(edges) >= 3
    assert edges[0][0] == edges[-1][1]
    assert all(edges[index][1] == edges[index + 1][0] for index in range(len(edges) - 1))
    assert [sample.is_fraud for sample in samples] == [False, False, False, True]


def test_generator_rejects_invalid_fraud_rates_and_pattern_names() -> None:
    generator = SyntheticTransactionGenerator(start_time=START_TIME)

    with pytest.raises(ValueError, match="fraud_rate"):
        generator.generate(2, fraud_rate=1.1)
    with pytest.raises(ValueError, match="Unknown fraud pattern"):
        generator.generate_fraud_scenario("UNKNOWN")
