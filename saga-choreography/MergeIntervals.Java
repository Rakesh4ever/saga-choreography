import java.util.*;

public class MergeIntervals {

    public static int[][] merge(int[][] intervals) {

        if (intervals == null || intervals.length == 0) {
            return new int[0][0];
        }

        Arrays.sort(intervals,
            Comparator.comparingInt(a -> a[0]));

        List<int[]> result = new ArrayList<>();

        int[] current = intervals[0].clone();

        for (int i = 1; i < intervals.length; i++) {

            int[] next = intervals[i];

            if (next[0] <= current[1]) {

                current[1] = Math.max(
                    current[1], next[1]);

            } else {

                result.add(current);
                current = next.clone();
            }
        }

        result.add(current);

        return result.toArray(new int[result.size()][]);
    }

    public static void main(String[] args) {

        int[][] input = {
            {1, 3},
            {2, 6},
            {8, 10},
            {15, 18}
        };

        int[][] output = merge(input);

        for (int[] interval : output) {
            System.out.println(
                Arrays.toString(interval));
        }
    }
}