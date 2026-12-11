from chaos.run import reconcile_notifications


def test_successful_delivery():
    result = reconcile_notifications(
        requested_ids=["n1", "n2"],
        database_notifications={
            "n1": "delivered",
            "n2": "delivered",
        },
        provider_receipts={
            "email_primary": {"n1": 1},
            "email_secondary": {"n2": 1},
        },
    )

    assert result["passed"] is True


def test_lost_notification():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "delivered"},
        provider_receipts={},
    )

    assert result["passed"] is False
    assert result["summary"]["lost"] == 1
    assert result["summary"]["status_mismatches"] == 1


def test_same_provider_duplicate():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "delivered"},
        provider_receipts={
            "email_primary": {"n1": 3},
        },
    )

    assert result["passed"] is False
    assert result["summary"]["duplicates"] == 1
    assert result["summary"]["excess_deliveries"] == 2


def test_cross_provider_duplicate():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "delivered"},
        provider_receipts={
            "email_primary": {"n1": 1},
            "email_secondary": {"n1": 1},
        },
    )

    assert result["passed"] is False
    assert result["summary"]["duplicates"] == 1
    assert result["summary"]["cross_provider_duplicates"] == 1


def test_unexpected_dead():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "dead"},
        provider_receipts={},
    )

    assert result["passed"] is False
    assert result["summary"]["unexpected_dead"] == 1
    assert result["summary"]["lost"] == 1


def test_provider_received_but_database_dead():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "dead"},
        provider_receipts={
            "email_primary": {"n1": 1},
        },
    )

    assert result["passed"] is False
    assert result["summary"]["lost"] == 0
    assert result["summary"]["unexpected_dead"] == 1
    assert result["summary"]["status_mismatches"] == 1


def test_missing_database_notification():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={},
        provider_receipts={
            "email_primary": {"n1": 1},
        },
    )

    assert result["passed"] is False
    assert result["summary"]["missing_database_notifications"] == 1


def test_unexpected_provider_receipt():
    result = reconcile_notifications(
        requested_ids=["n1"],
        database_notifications={"n1": "delivered"},
        provider_receipts={
            "email_primary": {
                "n1": 1,
                "unexpected": 1,
            },
        },
    )

    assert result["passed"] is False
    assert result["summary"]["unexpected_provider_receipts"] == 1
