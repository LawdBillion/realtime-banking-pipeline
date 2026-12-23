"""Shared enums. Imported by the generator, the validator AND the Spark pre-filter so they cannot drift apart."""

CURRENCIES = ("ZAR", "USD", "EUR", "GBP")
TRANSACTION_TYPES = ("PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "PAYMENT")
CHANNELS = ("ATM", "POS", "ONLINE", "MOBILE", "BRANCH")
SUPPORTED_SCHEMA_VERSIONS = (1, 2)

# Failure classes drive failed-event management:
#   RETRYABLE  - may succeed later without changing the event (e.g. the account master has not caught up yet)
#   PERMANENT  - the event itself is unusable; retrying cannot help (needs a producer fix, or an explicit discard)
RETRYABLE_REASONS = frozenset({"unknown_account"})
