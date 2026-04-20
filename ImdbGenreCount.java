import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class GenrePeriodCount {

    private static final double MIN_RATING = 7.0;
    private static final String FIELD_DELIMITER = ";";
    private static final String GENRE_DELIMITER = ",";
    private static final int EXPECTED_FIELD_COUNT = 6;
    private static final int FIELD_INDEX_TYPE = 1;
    private static final int FIELD_INDEX_YEAR = 3;
    private static final int FIELD_INDEX_RATING = 4;
    private static final int FIELD_INDEX_GENRES = 5;

    /** Title types treated as cinematic films for this analysis. */
    private static final Set<String> MOVIE_TYPES = new HashSet<>(
        Arrays.asList("movie", "tvMovie")
    );

    private static final int[][] PERIOD_BOUNDS = {
        {1991, 2000},
        {2001, 2010},
        {2011, 2020}
    };

    private static final String[] PERIOD_LABELS = {
        "[1991-2000]",
        "[2001-2010]",
        "[2011-2020]"
    };

    private static final String[][] GENRE_PAIRS = {
        {"Action", "Thriller"},
        {"Adventure", "Drama"},
        {"Comedy", "Romance"}
    };

    private static final String[] GENRE_PAIR_LABELS = {
        "Action;Thriller",
        "Adventure;Drama",
        "Comedy;Romance"
    };

    public static class GenrePeriodMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        private static final IntWritable ONE = new IntWritable(1);
        private final Text outputKey = new Text();

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line == null || line.isEmpty()) {
                return;
            }

            String[] fields = line.split(FIELD_DELIMITER, -1);
            if (fields.length < EXPECTED_FIELD_COUNT) {
                return;
            }

            String titleType = fields[FIELD_INDEX_TYPE].trim();
            if (!MOVIE_TYPES.contains(titleType)) {
                return;
            }

            int year;
            try {
                year = Integer.parseInt(fields[FIELD_INDEX_YEAR].trim());
            } catch (NumberFormatException e) {
                return;
            }
            int periodIndex = findPeriodIndex(year);
            if (periodIndex < 0) {
                return;
            }

            double rating;
            try {
                rating = Double.parseDouble(fields[FIELD_INDEX_RATING].trim());
            } catch (NumberFormatException e) {
                return;
            }
            if (rating < MIN_RATING) {
                return;
            }

            String genreField = fields[FIELD_INDEX_GENRES];
            if (genreField == null || genreField.isEmpty()) {
                return;
            }
            Set<String> movieGenres = new HashSet<>();
            for (String g : genreField.split(GENRE_DELIMITER)) {
                movieGenres.add(g.trim());
            }

            for (int i = 0; i < GENRE_PAIRS.length; i++) {
                String[] pair = GENRE_PAIRS[i];
                if (movieGenres.contains(pair[0]) && movieGenres.contains(pair[1])) {
                    String compositeKey =
                        PERIOD_LABELS[periodIndex] + "," + GENRE_PAIR_LABELS[i];
                    outputKey.set(compositeKey);
                    context.write(outputKey, ONE);
                }
            }
        }

        private int findPeriodIndex(int year) {
            for (int i = 0; i < PERIOD_BOUNDS.length; i++) {
                if (year >= PERIOD_BOUNDS[i][0] && year <= PERIOD_BOUNDS[i][1]) {
                    return i;
                }
            }
            return -1;
        }
    }

    public static class IntSumReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        private final IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) {
                sum += v.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: GenrePeriodCount <inputPath> <outputPath>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Genre Period Count");
        job.setJarByClass(GenrePeriodCount.class);

        job.setMapperClass(GenrePeriodMapper.class);
        job.setCombinerClass(IntSumReducer.class);
        job.setReducerClass(IntSumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
