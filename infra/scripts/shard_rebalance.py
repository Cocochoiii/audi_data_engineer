import argparse
import hashlib


def shard_for(key: str, shard_count: int) -> int:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return int(digest, 16) % shard_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute shard movement after scale-out")
    parser.add_argument("--old-shards", type=int, required=True)
    parser.add_argument("--new-shards", type=int, required=True)
    parser.add_argument("--keys-file", required=True, help="One routing key per line")
    args = parser.parse_args()

    moved = 0
    total = 0

    with open(args.keys_file, "r", encoding="utf-8") as handle:
        for line in handle:
            key = line.strip()
            if not key:
                continue
            total += 1
            if shard_for(key, args.old_shards) != shard_for(key, args.new_shards):
                moved += 1

    ratio = (moved / total * 100.0) if total else 0.0
    print(f"total_keys={total}")
    print(f"moved_keys={moved}")
    print(f"movement_ratio_pct={ratio:.2f}")


if __name__ == "__main__":
    main()
