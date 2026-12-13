"""
Settings of the self-review BBN pipeline, grouped by the script that uses them. The
scripts take only paths and modes (such as --selftest) on the command line.
"""

from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
SOLUTION_DIR = BASE_DIR.parents[2]

ENV_PATH = SOLUTION_DIR / ".env"
DUMP_NAME = "dblp.nt"                   # in solution/, or in a folder of that name there
BBN_DIR = BASE_DIR / "bbn_baselines"    # bbn_extract.py output, and everything after it

DOIS_PATH = BASE_DIR / "springer_dois.txt"      # one Springer DOI per line
ORCID_TSV = BASE_DIR / "dblp_orcid_raw.tsv"     # dblp_orcid_extract.py output

SCHEMA = "springer"          # the database schema of the scraped articles and authors
ORCID_TABLE = "author_orcid"  # dblp_orcid_match.py output, read by bbn_extract.py

# ---------------------------------------------------------------------------
# ORCID matching (dblp_orcid_extract.py, dblp_orcid_match.py)
# ---------------------------------------------------------------------------

DBLP_STORE = BASE_DIR / "dblp_store"    # the on-disk pyoxigraph store of the dblp dump
SPARQL_BATCH = 200           # DOIs per SPARQL VALUES block
INSERT_BATCH = 5000          # rows per INSERT into ORCID_TABLE

# ---------------------------------------------------------------------------
# Corpus construction (bbn_extract.py)
# ---------------------------------------------------------------------------

# A journal_id as a string, such as "10623": keep only its papers and authors (the baselines
# stay corpus-wide) and write bbn_corpus_<id>.json. None: the whole corpus.
JOURNAL_FILTER = None

GAP_CEILING_DAYS = 924       # tau: longer gaps stay out of mu_j/sigma_j and the edges
GAP_FLOOR_DAYS = 0.5         # delta: floor on the gap, keeps zero-day gaps finite
Z_REFERENCE_MIN_N = 30       # gaps <= tau a journal needs (and std > 0) for its own
                             # mu_j/sigma_j; below it, z falls back to the corpus reference.
                             # Mirrors FALLBACK_MIN_N below.

# The bins b of z: upper edges at pooled percentiles, fastest first.
Z_BINS = ["typical", "mild_fast", "extreme", "very_extreme", "ultra_extreme"]
PCT_EDGES = [(0.1, "ultra_extreme"), (1, "very_extreme"), (5, "extreme"), (15, "mild_fast")]
# The pooled percentiles written to config.z_percentiles; the z-edge sweep below can only
# use these.
Z_PERCENTILES = [0.1, 0.5, 1, 2, 5, 10, 15, 25, 50]

# The covariates of a gap: article type t_i and page class s_i.
# Type metadata containing one of these makes a paper fast_type.
FAST_TYPE_KEYWORDS = (
    "editorial", "erratum", "correction", "corrigendum", "comment",
    "letter", "preface", "introduction", "book review", "obituary",
    "addendum", "retraction", "foreword", "in memoriam",
)
# Title prefixes that relabel a paper of a generic type (e.g. "Article") as fast_type.
# Prefixes only, so "An introduction to ..." is not caught.
FAST_TITLE_PATTERNS = (
    r"(guest\s+)?editorial\b",
    r"editor['’`s]*\s+(note|introduction|message|perspective|comment)\b",
    r"from\s+the\s+editors?\b",
    r"preface\b",
    r"foreword\b",
    r"in\s+memoriam\b",
    r"obituar(y|ies)\b",
    r"erratum\b",
    r"corrigendum\b",
    r"retraction\s+note\b",
    r"retraction:",
    r"addendum\b",
    r"reply\s+to\b",
    r"response\s+to\s+(the\s+)?comment",
    r"introduction\s+to\s+the\s+special\s+(issue|section)\b",
    r"special\s+(issue|section)\s*(?::|on\b)",
)
SHORT_PAGES_MAX = 4          # page class `short` up to this many pages

# ---------------------------------------------------------------------------
# The model (bbn_infer.py)
# ---------------------------------------------------------------------------

ENTRY_GATE_Z = -3.0          # Westerbaan's outlier cut: a gap with z below this
MIN_RECORD = 5               # n_min: gaps an author needs to be scored

PRIOR = 0.95                 # pi = P(H=1)
ALPHA = 0.50                 # alpha: manipulated share of an attacking author's papers

# m(b): the bin distribution of a manipulated paper's gap. Keys match Z_BINS; sums to 1.
MANIP_DIST = {"typical": 0.0, "mild_fast": 0.10, "extreme": 0.25,
              "very_extreme": 0.40, "ultra_extreme": 0.25}

PSEUDO_COUNT = 0.5           # lambda: added to every bin of the baseline distribution
FALLBACK_MIN_N = 30          # N_min: papers a fallback level needs

REMAIN_THRESHOLD = 0.50      # P(H=1 | E) below this remains on the outlier list

# ---------------------------------------------------------------------------
# The sensitivity sweeps (bbn_infer.py, and the variants of bbn_plant.py)
# ---------------------------------------------------------------------------

PRIOR_SWEEP = [0.99, 0.98, 0.95, 0.90, 0.80]
ALPHA_SWEEP = [0.10, 0.20, 0.30, 0.40, 0.50]

# Alternative shapes for m(b).
MANIP_SWEEP = {
    "default":   dict(MANIP_DIST),
    "deep-tail": {"typical": 0.0, "mild_fast": 0.05, "extreme": 0.15, "very_extreme": 0.30, "ultra_extreme": 0.50},
    "uniform":   {"typical": 0.0, "mild_fast": 0.25, "extreme": 0.25, "very_extreme": 0.25, "ultra_extreme": 0.25},
    "shallow":   {"typical": 0.0, "mild_fast": 0.40, "extreme": 0.30, "very_extreme": 0.20, "ultra_extreme": 0.10},
}

# Percentiles for the mild_fast/typical edge. Each must be in Z_PERCENTILES (the corpus's
# config.z_percentiles), or bbn_infer.py and bbn_plant.py stop.
Z_OUTER_PCT_SWEEP = [10, 15, 25]
Z_OUTER_PCT_DEFAULT = PCT_EDGES[-1][0]   # the outer edge of the extract (15)

# ---------------------------------------------------------------------------
# Planted attacks (bbn_plant.py)
# ---------------------------------------------------------------------------

# A self-reviewed paper: its gap becomes PLANT_DAYS days, or stays if it is shorter already.
PLANT_DAYS = [1, 3, 7, 14, 30]
# Self-reviewed papers per author: a number, or a share of the author's papers, rounded up.
# Only papers of a peer-reviewed article type (normal_type) are planted.
PLANT_PAPERS = [1, 2, 3, "25%", "50%", "100%"]
PLANT_AUTHORS = 500          # drawn from the scored authors that no variant leaves
PLANT_SEED = 1
