import math

from metasmith.models.solver_rng import (
    chacha_block, seed_to_key, ChaCha8, DecisionStream,
    top_k_indices, argmax_index, argmin_index,
)

class TestChaChaCore:
    def test_rfc8439_block_vector(self):
        # RFC 8439 section 2.3.2. This is the only external anchor in the whole
        # contract: it proves the permutation is the reference one rather than
        # something that merely agrees with itself. The 8-round stream the
        # solver uses is the same permutation with fewer double-rounds.
        key = bytes(range(32))
        nonce = bytes.fromhex("000000090000004a00000000")
        assert chacha_block(key, 1, nonce, rounds=20) == [
            0xE4E7F110, 0x15593BD1, 0x1FDD0F50, 0xC47120A3,
            0xC7F4D1C7, 0x0368C033, 0x9AAA2204, 0x4E6CD4C3,
            0x466482D2, 0x09AA9F07, 0x05D7C214, 0xA2028BD9,
            0xD19C12B5, 0xB94E16DE, 0xE883D0CB, 0x4E3C50A2,
        ]

    def test_seed_to_key_is_little_endian_then_zeros(self):
        assert seed_to_key(42) == bytes([42]) + bytes(31)
        assert seed_to_key(0x0102030405060708) == bytes([8, 7, 6, 5, 4, 3, 2, 1]) + bytes(24)

    def test_stream_is_pinned_and_matches_rand_chacha(self):
        # Verified against `rand_chacha` 0.10.0 via
        # `ChaCha8Rng::from_seed(seed_to_key(42))` and eight `next_u32` calls,
        # which produced these words exactly. Pinned here so the Rust port has
        # a target and so any drift in either implementation is loud.
        rng = ChaCha8(42)
        assert [rng.next_u32() for _ in range(8)] == [
            0x198FA887, 0x59273471, 0x169DF72B, 0x49238AA4,
            0x64FC90F6, 0x7E54361F, 0x96CEF6E2, 0x5E2E306A,
        ]

    def test_block_boundary_advances_the_counter(self):
        # Word 16 must come from block 1, not from a re-emitted block 0.
        first = [ChaCha8(1).next_u32() for _ in range(1)][0]
        rng = ChaCha8(1)
        words = [rng.next_u32() for _ in range(32)]
        assert words[:16] == chacha_block(seed_to_key(1), 0)
        assert words[16:] == chacha_block(seed_to_key(1), 1)
        assert words[0] == first


class TestBoundedInt:
    def test_degenerate_bounds_consume_no_words(self):
        # Part of the contract, not an optimisation: a stream that drifts by
        # one word against the other implementation diverges from there on.
        rng = DecisionStream(3)
        assert rng.bounded_int(1) == 0
        assert rng.bounded_int(0) == 0
        assert rng.bounded_int(-5) == 0
        assert rng.draws == 0

    def test_power_of_two_never_rejects(self):
        rng = DecisionStream(3)
        for _ in range(500): rng.bounded_int(256)
        assert rng.draws == 500

    def test_uniform_enough(self):
        rng = DecisionStream(11)
        n, trials = 7, 70000
        counts = [0]*n
        for _ in range(trials): counts[rng.bounded_int(n)] += 1
        expected = trials/n
        chi2 = sum((c-expected)**2/expected for c in counts)
        assert chi2 < 22.5, counts


class TestOrderingRules:
    def test_top_k_is_best_first_and_ties_go_to_the_lower_index(self):
        assert top_k_indices([1.0, 3.0, 3.0, 2.0], 3) == [1, 2, 3]
        assert top_k_indices([1.0, 2.0], 5) == [1, 0]
        assert top_k_indices([], 3) == []
        assert top_k_indices([1.0], 0) == []
        assert argmax_index([1.0, 5.0, 5.0, 2.0]) == 1
        assert argmin_index([3.0, 1.0, 1.0, 2.0]) == 1
        assert argmax_index([2.0]) == 0

    def test_nan_ranks_last_everywhere(self):
        nan = math.nan
        assert argmax_index([nan, 1.0]) == 1
        assert argmin_index([nan, 1.0]) == 1
        assert top_k_indices([nan, 1.0, 2.0], 3) == [2, 1, 0]


class TestPickTopK:
    def test_picks_within_the_top_k(self):
        rng = DecisionStream(19)
        scores = [0.0, 9.0, 8.0, 9.0]
        picks = {rng.pick_top_k(scores, 2) for _ in range(200)}
        assert picks == {1, 3}

    def test_k_of_one_is_deterministic_and_free(self):
        rng = DecisionStream(19)
        scores = [0.0, 9.0, 8.0]
        assert all(rng.pick_top_k(scores, 1) == 1 for _ in range(100))
        assert rng.draws == 0
