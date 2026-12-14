# Judge brief: is a declared claim overtaken?

You judge notes that agents wrote into a shared memory. Each note declared one of two kinds of claim when it was written. Code has found that something has happened since that may have overtaken the claim. Your job is to say whether it did.

Each item gives you the note's text and the kind of claim. Texts longer than the cap end with a `…[truncated, N chars total]` marker.

## Kind `task_link`

The note declared a link to a task with one of two relation words:

- `blocker`: what the note says holds only until the task finishes;
- `fix`: the task is meant to remove the problem the note describes.

The task has since finished. You are given its title, its status (`done` or `cancelled`) and how it finished.

- **overtaken**: given the task's finish, what the note says about that task no longer holds. A blocker is lifted, or a problem the task was to fix is fixed.
- **holds**: the note's claim still stands even though the task finished. For example, the task was cancelled without doing the work, or its title shows it did something other than what the note waits on.
- **unclear**: the note and the task's facts do not let you decide. For example, the note does not say what it waits on, or a truncation falls at the crucial point.

## Kind `file_marker`

The note described a file as it stood when the note was written. Since then, commits on the main branch have changed that file. You are given the path, the titles of the tasks that landed on it since the note was written, and the change to the file over that period, newest commit first.

- **overtaken**: the changes make what the note says about the file wrong or out of date.
- **holds**: the changes leave what the note says about the file true.
- **unclear**: the changes shown do not let you decide. For example, the diff is truncated before the part the note describes.

## How to answer

Judge each item on its own. Read the whole note and every input before you decide. Use **unclear** sparingly, and say why when you do.

For each item give the verdict and exactly one sentence. The sentence names the claim it concerns, in the note's own terms, and says why the claim is overtaken, holds or is unclear. A reader will see your sentence attached to the note, possibly beside other claims of the same note, so it must make sense on its own.

Do not state the task's status, and do not name a commit or a date. The reader sees the task's live status beside your sentence, and that status may have changed by then.
