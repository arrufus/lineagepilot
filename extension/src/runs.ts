/**
 * Runs of one piece of work that may overlap, such as the review's: each result is shown as its
 * run ends, unless a run that started later has been shown already, so what is shown never goes
 * back to an older result.
 *
 * Dropping every run that a later one overtook showed nothing new while runs kept starting: on
 * Windows a review takes seconds, and one started every second or two, as the index changed while
 * the readers read and as each review's own Git status run fired, so none ended before the next
 * began (LP-l21).
 */
export class Runs {
  private started = 0;
  private shown = 0;

  /** How many runs have started. */
  get count(): number {
    return this.started;
  }

  /** A new run's number. */
  start(): number {
    return ++this.started;
  }

  /** Whether the run that ended is to be shown: no run started after it has been. */
  show(run: number): boolean {
    if (run < this.shown) {
      return false;
    }
    this.shown = run;
    return true;
  }

  /** Whether a run started after this one is still going. */
  overtaken(run: number): boolean {
    return run < this.started && this.shown < this.started;
  }
}
