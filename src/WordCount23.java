package org.fsaam;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.FileOutputFormat;
import org.apache.hadoop.mapred.JobClient;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.hadoop.util.GenericOptionsParser;

public class WordCount23 extends Configured implements Tool {
 
  public static class MapClass extends MapReduceBase
        implements Mapper<LongWritable, Text, Text, IntWritable> {

    public static boolean isInteger(String chaine) {
        try {
            int i = Integer.parseInt(chaine);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    public void map(LongWritable key, Text value,
                    OutputCollector<Text, IntWritable> output,
                    Reporter reporter) throws IOException {

        String line = value.toString();
        StringTokenizer itr = new StringTokenizer(line);

        String word1 = itr.nextToken();
        String word2 = itr.nextToken();
        word2 += ", ";

        while (itr.hasMoreTokens()) {
            String string = itr.nextToken();
            if (isInteger(string)) {
                output.collect(new Text(word2), new IntWritable(Integer.parseInt(string)));
            }
        }
    }
}

  
  /**
   * Une classe de réducteur qui émet la somme des valeurs d'entrée.
   */
  public static class Reduce extends MapReduceBase
    implements Reducer<Text, IntWritable, Text, IntWritable> {
    
    public void reduce(Text key, Iterator<IntWritable> values,
                       OutputCollector<Text, IntWritable> output, 
                       Reporter reporter) throws IOException {
      int sum = 0;
      while (values.hasNext()) {
        sum += values.next().get();
      }
      output.collect(key, new IntWritable(sum));
    }
  }
  
  /**
   * Le pilote principal du programme de MapReduce du Word Count.
   * Appeler cette méthode pour soumettre le travail de mappage/réduction.
   */
  public int run(String[] args) throws Exception {
    JobConf conf = new JobConf(getConf(), WordCount23.class);
	String[] other_args = new GenericOptionsParser(conf, args).getRemainingArgs();
	if (other_args.length != 2) {
		 System.err.println("Usage: CommentWordCount <in> <out>");
		 System.exit(2);
	 }
    conf.setJobName("wordcount23");
    conf.setOutputKeyClass(Text.class); // les clés sont des mots
    conf.setOutputValueClass(IntWritable.class); // les valeurs sont des entiers
    conf.setMapperClass(MapClass.class);        
    conf.setCombinerClass(Reduce.class);
    conf.setReducerClass(Reduce.class);
	FileInputFormat.addInputPath(conf, new Path(other_args[0]));
	FileOutputFormat.setOutputPath(conf, new Path(other_args[1]));
    JobClient.runJob(conf);
    return 0;
  }
  
  
  public static void main(String[] args) throws Exception {
    int res = ToolRunner.run(new Configuration(), new WordCount23(), args);
    System.exit(res);
  }

}
