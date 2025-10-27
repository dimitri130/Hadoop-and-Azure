/**
 * MapReduce job that pipes input to output as MapReduce-created key-val pairs
 */

import java.io.IOException;
import java.util.StringTokenizer;
import org.json.simple.*;
import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.lib.input.*;
import org.apache.hadoop.mapreduce.lib.output.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * ClickRate MapReduce job that reads from log files for impressions and clicks and maps
 * an impression id to each page url and advertisement id pair for the impressions log and an impression id and whether or not the impression was clicked 
 * These are then aggregated and passed to the reduce function which receives
 * the impression id and a list of values with either one or two values (click
 * or impression) which are then reduced into an output of key value pair with
 * impression id for the key and either a 0 if there was a corresponding click
 * log (the advertisement wasn't clicked) or a 1 (it was clicked)
 * This is then passed to another reudce function which receives the impression
 * id and determines the rate of clicks out by comparing the number of
 * impression id key pairs with value 0 versus value 1 and returns the
 * percentage of click rate to the user.  
 * 
 *
 */
public class clickRate {

public static void main(String[] args) throws Exception {
	if (args.length < 3) {
		System.err.println("Error: Wrong number of parameters");
		System.err.println("Expected: [in] [out]");
		System.exit(1);
	}

	Configuration conf = new Configuration();
			 
	Job job = Job.getInstance(conf, "clickRate job");
	job.setJarByClass(clickRate.class);

	// set the Mapper and Reducer functions we want

    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    
	job.setMapperClass(clickRate.impressionIDMapper.class);
	job.setReducerClass(clickRate.clickRateReducer.class);

    job.setInputFormatClass(TextInputFormat.class);
    job.setOutputFormatClass(SequenceFileOutputFormat.class);

	// input arguments tell us where to get/put things in HDFS
	FileInputFormat.addInputPath(job, new Path(args[0]));
    FileInputFormat.addInputPath(job, new Path(args[1]));
    
    Path tmpPath = new Path("temp");

	FileOutputFormat.setOutputPath(job, tmpPath);
    FileSystem fs = FileSystem.get(conf);
    if (fs.exists(tmpPath)) {
        fs.delete(tmpPath, true);
    }

    if (!job.waitForCompletion(true)){
        throw new IOException("join job failed");
    }

    Job job1 = Job.getInstance(conf, "merger job"); 
    job1.setJarByClass(clickRate.class);

    job1.setOutputKeyClass(Text.class);
    job1.setOutputValueClass(DoubleWritable.class);
    job1.setMapOutputValueClass(Text.class);
    job1.setReducerClass(merger.class);
    job1.setInputFormatClass(SequenceFileInputFormat.class);
    job1.setOutputFormatClass(TextOutputFormat.class);

    FileInputFormat.setInputPaths(job1, tmpPath);
    FileOutputFormat.setOutputPath(job1, new Path(args[2]));
	// ternary operator - a compact conditional that just returns 0 or 1
	System.exit(job1.waitForCompletion(true) ? 0 : 1);
}

/**
 * map: (Object, Text) -- (Text, LongWritable)
 * NOTE: Keys must implement WritableComparable, values must implement Writable
 */
public static class impressionIDMapper extends Mapper < Object, Text, 
                                                    Text, Text> {

    // String to store referrerrererrrer and ad id
    private Text siteAndAd = new Text();

    // Weird variable declaration
    private Text one = new Text("1");
    private Text zero = new Text("0");

    // Obj to parse JSON lines
    private JSONParser jsonParser = new JSONParser();

	@Override
	public void map(Object key, Text val, Context context)
		throws IOException, InterruptedException {

		// write (key, val) out to memory/disk
		// uncomment for debugging
//		System.out.println("key: "+key+" val: "+val);

        String currLine = val.toString();

        try {

            // Use json.simple to parse JSON lines and extract the values
            //-  then put those values into siteAndAd Text.
            JSONObject jsonObject = (JSONObject) jsonParser.parse(currLine);



            // If log was a click, write key-value pair of the string that
            // holds referrer and ad id and a one as the value. 
            // If impression, write a zero. 
           if(jsonObject.containsKey("referrer")){
             String pageUrl = (String) jsonObject.get("pageUrl");
             String adId = (String) jsonObject.get("adId");
             String impressionId = (String) jsonObject.get("impressionId"); 
             siteAndAd.set(jsonObject.get("referrer") + "," + adId);
             context.write(new Text(impressionId), siteAndAd);
           } else{
             String impressionId = (String) jsonObject.get("impressionId"); 
             context.write(new Text(impressionId), new Text("1"));
           }


        } catch (ParseException e) { 
            e.printStackTrace();
        }
	}
}

/**
 * reduce: (Text, LongWritable) -- (Text, DoubleWritable)
 */
public static class clickRateReducer extends Reducer < Text, Text, 
                                                       Text, Text> {
    @Override
	public void reduce(Text key, Iterable<Text> val, Context context) 
		throws IOException, InterruptedException {
		   // uncomment for debugging
		   //System.out.println("key: "+key+" val: "+val);

           Text click = new Text("0"); 
           Text value = new Text(" "); 

           for (Text v : val) {
               if(v.toString().equals("1")){
                   click.set("1");
               }
               else{
                   value.set(v.toString()); 
               }
           }

           System.out.println("key: " + value.toString() + "value: " + click.toString());
           context.write(value, click);
           
		}
	}

public static class merger extends Reducer < Text, Text, Text, DoubleWritable> {

    private DoubleWritable clickRate = new DoubleWritable();
	public void reduce(Text key, Iterable<Text> val, Context context) 
		throws IOException, InterruptedException {

		   // uncomment for debugging
		   System.out.println("key: "+key+" val: "+val);

           double numImpressions = 0;
           double numClicks = 0;
           
           for (Text v : val) {
             if (v.toString().equals("0")){
               numImpressions++;
             } else if (v.toString().equals("1")){ 
                 numImpressions++;
                 numClicks++;
             }
           }

           double cr = (numImpressions > 0) ? (double) numClicks/numImpressions : 0.0;
           clickRate.set(cr);

           context.write(key, clickRate);
           
		}
}
}
    
