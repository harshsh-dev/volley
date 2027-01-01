package io.github.lightkeel;

import java.util.List;

/**
 * A page of {@link Client#tasks}, newest first.
 *
 * @param tasks the tasks of the page
 * @param next pass to {@link TaskFilter#after} for the next page; null on the last one
 */
public record TaskPage(List<TaskSummary> tasks, String next) {
    public TaskPage {
        tasks = List.copyOf(tasks);
    }
}
