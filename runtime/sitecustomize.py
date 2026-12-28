"""Worker-only GC tuning for the short-lived headless Vibe process."""
import gc

# Avoid repeatedly scanning the import graph. Keep cyclic collection enabled
# and preserve this interpreter's thresholds for the older generations.
gc.set_threshold(12000, *gc.get_threshold()[1:])
