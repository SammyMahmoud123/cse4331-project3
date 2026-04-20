import java.io.IOException;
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

public class ImdbGenreCount {

    private static final IntWritable ONE = new IntWritable(1);

    public static class MapperClass extends Mapper<Object, Text, Text, IntWritable> {

        private Text outputKey = new Text();

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] fields = value.toString().split(";");

            if (fields.length < 6) return;

            String type = fields[1];
            int year;
            double rating;
            String genres = fields[5];

            try {
                year = Integer.parseInt(fields[3]);
                rating = Double.parseDouble(fields[4]);
            } catch (Exception e) {
                return;
            }

            if (!type.equals("movie")) return;
            if (rating < 7.0) return;

            String period = getPeriod(year);
            if (period == null) return;

            Set<String> genreSet = new HashSet<>();
            for (String g : genres.split(",")) {
                genreSet.add(g.trim());
            }

            if (genreSet.contains("Action") && genreSet.contains("Thriller")) {
                outputKey.set(period + ",Action;Thriller");
                context.write(outputKey, ONE);
            }

            if (genreSet.contains("Adventure") && genreSet.contains("Drama")) {
                outputKey.set(period + ",Adventure;Drama");
                context.write(outputKey, ONE);
            }

            if (genreSet.contains("Comedy") && genreSet.contains("Romance")) {
                outputKey.set(period + ",Comedy;Romance");
                context.write(outputKey, ONE);
            }
        }

        private String getPeriod(int year) {
            if (year >= 1991 && year <= 2000) return "[1991-2000]";
            if (year >= 2001 && year <= 2010) return "[2001-2010]";
            if (year >= 2011 && year <= 2020) return "[2011-2020]";
            return null;
        }
    }

    public static class ReducerClass extends Reducer<Text, IntWritable, Text, IntWritable> {

        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {

            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }

            context.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "IMDb Genre Count");

        job.setJarByClass(ImdbGenreCount.class);

        job.setMapperClass(MapperClass.class);
        job.setCombinerClass(ReducerClass.class);
        job.setReducerClass(ReducerClass.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
