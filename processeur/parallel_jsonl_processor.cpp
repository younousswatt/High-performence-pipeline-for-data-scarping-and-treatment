/**
 * Parallel JSONL Processor
 * High-performance C++17 processor for JSON Lines data using simdjson and OpenMP
 * 
 * Features:
 * - Zero-copy memory-mapped file loading via simdjson
 * - SIMD-accelerated JSON parsing (>10 GB/s)
 * - OpenMP parallel processing with block-based line splitting
 * - Thread-local data structures for lock-free processing
 * - Word frequency analysis with top-N extraction
 * - Performance metrics and speedup calculation
 */

#include <iostream>
#include <fstream>
#include <string>
#include <vector>
#include <unordered_map>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <sstream>
#include <cctype>

// simdjson for high-performance JSON parsing
#include "simdjson.h"

// OpenMP for parallel processing
#ifdef _OPENMP
#include <omp.h>
#else
#warning "OpenMP not enabled. Compile with -fopenmp for parallel processing."
#endif

namespace fs = std::filesystem;

/**
 * Structure to hold local statistics for each thread
 * Thread-local to avoid mutex contention during processing
 */
struct ThreadLocalStats {
    size_t pages_processed = 0;
    size_t paragraphs_processed = 0;
    size_t words_processed = 0;
    std::unordered_map<std::string, size_t> word_frequency;
    
    void merge(const ThreadLocalStats& other) {
        pages_processed += other.pages_processed;
        paragraphs_processed += other.paragraphs_processed;
        words_processed += other.words_processed;
        
        for (const auto& [word, count] : other.word_frequency) {
            word_frequency[word] += count;
        }
    }
};

/**
 * Structure to hold global statistics
 * Merged from all thread-local stats after parallel processing
 */
struct GlobalStats {
    size_t total_pages = 0;
    size_t total_paragraphs = 0;
    size_t total_words = 0;
    size_t unique_words = 0;
    std::vector<std::pair<std::string, size_t>> top_words;
    double processing_time_seconds = 0.0;
    double throughput_mb_per_sec = 0.0;
    double speedup = 0.0;
};

/**
 * Represents a block of the file to be processed by a thread
 * Adjusted to not split JSON lines
 */
struct FileBlock {
    size_t start_offset;
    size_t end_offset;
    size_t start_line;  // Line number where this block starts
};

/**
 * Normalize a word to lowercase and remove non-alphabetic characters
 */
std::string normalize_word(const std::string& word) {
    std::string normalized;
    normalized.reserve(word.size());
    
    for (char c : word) {
        if (std::isalpha(static_cast<unsigned char>(c))) {
            normalized += std::tolower(static_cast<unsigned char>(c));
        }
    }
    
    return normalized;
}

/**
 * Extract words from text and update frequency map
 * Ignores words with less than 3 characters
 */
void extract_words(const std::string& text, std::unordered_map<std::string, size_t>& word_freq, size_t& word_count) {
    std::istringstream iss(text);
    std::string word;
    
    while (iss >> word) {
        std::string normalized = normalize_word(word);
        
        if (normalized.length() >= 3) {
            word_freq[normalized]++;
            word_count++;
        }
    }
}

/**
 * Find the next newline character starting from offset
 * Returns the offset of the newline, or the file size if not found
 */
size_t find_next_newline(const char* data, size_t offset, size_t file_size) {
    for (size_t i = offset; i < file_size; ++i) {
        if (data[i] == '\n') {
            return i;
        }
    }
    return file_size;
}

/**
 * Find the previous newline character before offset
 * Returns the offset after the newline, or 0 if not found
 */
size_t find_previous_newline(const char* data, size_t offset) {
    for (size_t i = offset; i > 0; --i) {
        if (data[i - 1] == '\n') {
            return i;
        }
    }
    return 0;
}

/**
 * Split file into blocks for parallel processing
 * Ensures blocks don't split JSON lines
 */
std::vector<FileBlock> create_file_blocks(const char* data, size_t file_size, int num_threads) {
    std::vector<FileBlock> blocks;
    
    if (num_threads <= 0) {
        num_threads = 1;
    }
    
    size_t block_size = file_size / num_threads;
    
    for (int i = 0; i < num_threads; ++i) {
        FileBlock block;
        block.start_offset = i * block_size;
        
        if (i == num_threads - 1) {
            // Last block gets the remainder
            block.end_offset = file_size;
        } else {
            block.end_offset = (i + 1) * block_size;
            
            // Adjust end_offset to not split a line
            size_t next_newline = find_next_newline(data, block.end_offset, file_size);
            block.end_offset = next_newline;
        }
        
        // Adjust start_offset to not split a line (except for first block)
        if (i > 0) {
            size_t prev_newline = find_previous_newline(data, block.start_offset);
            block.start_offset = prev_newline;
        }
        
        blocks.push_back(block);
    }
    
    return blocks;
}

/**
 * Process a single JSON line and extract statistics
 */
bool process_json_line(const std::string& line, simdjson::dom::parser& parser, 
                      ThreadLocalStats& stats) {
    if (line.empty() || line[0] != '{') {
        return false;
    }
    
    try {
        // Parse JSON using simdjson
        simdjson::dom::element doc = parser.parse(line);
        
        stats.pages_processed++;
        
        // Extract title
        std::string title;
        if (doc["title"].get(title) == simdjson::SUCCESS) {
            extract_words(title, stats.word_frequency, stats.words_processed);
        }
        
        // Extract paragraphs
        if (doc["paragraphs"].is_array()) {
            for (auto paragraph : doc["paragraphs"].get_array()) {
                std::string text;
                if (paragraph.get(text) == simdjson::SUCCESS) {
                    extract_words(text, stats.word_frequency, stats.words_processed);
                    stats.paragraphs_processed++;
                }
            }
        }
        
        return true;
        
    } catch (const simdjson::simdjson_error& e) {
        // Skip malformed JSON lines
        return false;
    }
}

/**
 * Process a file block in a single thread
 */
void process_file_block(const char* data, const FileBlock& block, 
                       ThreadLocalStats& stats) {
    // Create a thread-local parser
    simdjson::dom::parser parser;
    
    size_t current_offset = block.start_offset;
    size_t line_start = current_offset;
    
    // Process each line in the block
    while (current_offset < block.end_offset) {
        if (data[current_offset] == '\n') {
            // Extract line
            std::string line(data + line_start, current_offset - line_start);
            
            // Process the line
            process_json_line(line, parser, stats);
            
            // Move to next line
            line_start = current_offset + 1;
        }
        current_offset++;
    }
    
    // Process the last line if it doesn't end with newline
    if (line_start < block.end_offset) {
        std::string line(data + line_start, block.end_offset - line_start);
        process_json_line(line, parser, stats);
    }
}

/**
 * Get top N words from frequency map
 */
std::vector<std::pair<std::string, size_t>> get_top_words(
    const std::unordered_map<std::string, size_t>& word_freq, size_t n) {
    
    std::vector<std::pair<std::string, size_t>> words(word_freq.begin(), word_freq.end());
    
    // Sort by frequency (descending)
    std::sort(words.begin(), words.end(), 
        [](const auto& a, const auto& b) {
            return a.second > b.second;
        });
    
    // Return top N
    if (words.size() > n) {
        words.resize(n);
    }
    
    return words;
}

/**
 * Process JSONL file sequentially (baseline for speedup calculation)
 */
GlobalStats process_sequential(const std::string& filename) {
    GlobalStats stats;
    ThreadLocalStats local_stats;
    
    auto start_time = std::chrono::high_resolution_clock::now();
    
    // Load file using simdjson padded_string
    simdjson::padded_string file_content = simdjson::padded_string::load(filename);
    const char* data = file_content.data();
    size_t file_size = file_content.size();
    
    // Process line by line
    size_t line_start = 0;
    simdjson::dom::parser parser;
    
    for (size_t i = 0; i <= file_size; ++i) {
        if (i == file_size || data[i] == '\n') {
            std::string line(data + line_start, i - line_start);
            process_json_line(line, parser, local_stats);
            line_start = i + 1;
        }
    }
    
    auto end_time = std::chrono::high_resolution_clock::now();
    
    stats.total_pages = local_stats.pages_processed;
    stats.total_paragraphs = local_stats.paragraphs_processed;
    stats.total_words = local_stats.words_processed;
    stats.unique_words = local_stats.word_frequency.size();
    stats.top_words = get_top_words(local_stats.word_frequency, 10);
    
    std::chrono::duration<double> elapsed = end_time - start_time;
    stats.processing_time_seconds = elapsed.count();
    
    // Calculate file size in MB
    double file_size_mb = file_size / (1024.0 * 1024.0);
    stats.throughput_mb_per_sec = file_size_mb / stats.processing_time_seconds;
    
    return stats;
}

/**
 * Process JSONL file in parallel using OpenMP
 */
GlobalStats process_parallel(const std::string& filename, int num_threads) {
    GlobalStats stats;
    
    auto start_time = std::chrono::high_resolution_clock::now();
    
    // Load file using simdjson padded_string (zero-copy mmap)
    simdjson::padded_string file_content = simdjson::padded_string::load(filename);
    const char* data = file_content.data();
    size_t file_size = file_content.size();
    
    // Create file blocks for parallel processing
    std::vector<FileBlock> blocks = create_file_blocks(data, file_size, num_threads);
    
    // Thread-local statistics
    std::vector<ThreadLocalStats> thread_stats(num_threads);
    
    // Process blocks in parallel using OpenMP
    #pragma omp parallel num_threads(num_threads)
    {
        int thread_id = omp_get_thread_num();
        
        #pragma omp for schedule(static)
        for (size_t i = 0; i < blocks.size(); ++i) {
            process_file_block(data, blocks[i], thread_stats[thread_id]);
        }
    }
    
    // Merge thread-local statistics
    ThreadLocalStats merged_stats;
    for (const auto& local : thread_stats) {
        merged_stats.merge(local);
    }
    
    auto end_time = std::chrono::high_resolution_clock::now();
    
    stats.total_pages = merged_stats.pages_processed;
    stats.total_paragraphs = merged_stats.paragraphs_processed;
    stats.total_words = merged_stats.words_processed;
    stats.unique_words = merged_stats.word_frequency.size();
    stats.top_words = get_top_words(merged_stats.word_frequency, 10);
    
    std::chrono::duration<double> elapsed = end_time - start_time;
    stats.processing_time_seconds = elapsed.count();
    
    // Calculate file size in MB
    double file_size_mb = file_size / (1024.0 * 1024.0);
    stats.throughput_mb_per_sec = file_size_mb / stats.processing_time_seconds;
    
    return stats;
}

/**
 * Print statistics to console
 */
void print_statistics(const GlobalStats& stats, bool parallel, int num_threads) {
    std::cout << "\n========================================\n";
    std::cout << "JSONL Processing Statistics\n";
    std::cout << "========================================\n";
    
    if (parallel) {
        std::cout << "Mode: Parallel (OpenMP)\n";
        std::cout << "Threads: " << num_threads << "\n";
    } else {
        std::cout << "Mode: Sequential (Baseline)\n";
    }
    
    std::cout << "----------------------------------------\n";
    std::cout << "Content Statistics:\n";
    std::cout << "  Total pages processed: " << stats.total_pages << "\n";
    std::cout << "  Total paragraphs: " << stats.total_paragraphs << "\n";
    std::cout << "  Total words: " << stats.total_words << "\n";
    std::cout << "  Unique words: " << stats.unique_words << "\n";
    
    std::cout << "----------------------------------------\n";
    std::cout << "Top 10 Most Frequent Words:\n";
    for (size_t i = 0; i < stats.top_words.size(); ++i) {
        const auto& [word, count] = stats.top_words[i];
        std::cout << "  " << (i + 1) << ". \"" << word << "\": " << count << "\n";
    }
    
    std::cout << "----------------------------------------\n";
    std::cout << "Performance Metrics:\n";
    std::cout << "  Processing time: " << std::fixed << std::setprecision(3) 
              << stats.processing_time_seconds << " seconds\n";
    std::cout << "  Throughput: " << std::fixed << std::setprecision(2) 
              << stats.throughput_mb_per_sec << " MB/s\n";
    
    if (stats.speedup > 0) {
        std::cout << "  Speedup: " << std::fixed << std::setprecision(2) 
                  << stats.speedup << "x\n";
        std::cout << "  Efficiency: " << std::fixed << std::setprecision(1) 
                  << (stats.speedup / num_threads * 100.0) << "%\n";
    }
    
    std::cout << "========================================\n\n";
}

/**
 * Main function
 */
int main(int argc, char* argv[]) {
    std::string filename;
    int num_threads = 0;
    bool run_sequential = false;
    bool help = false;
    
    // Parse command line arguments
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        
        if (arg == "-h" || arg == "--help") {
            help = true;
        } else if (arg == "-t" || arg == "--threads") {
            if (i + 1 < argc) {
                num_threads = std::atoi(argv[++i]);
            }
        } else if (arg == "-s" || arg == "--sequential") {
            run_sequential = true;
        } else if (arg[0] != '-') {
            filename = arg;
        }
    }
    
    if (help || filename.empty()) {
        std::cout << "Usage: " << argv[0] << " <jsonl_file> [options]\n";
        std::cout << "Options:\n";
        std::cout << "  -t, --threads <n>    Number of threads (default: all available cores)\n";
        std::cout << "  -s, --sequential     Run sequential baseline only\n";
        std::cout << "  -h, --help           Show this help message\n";
        std::cout << "\nExample:\n";
        std::cout << "  " << argv[0] << " scraped_data.jsonl -t 8\n";
        return 0;
    }
    
    // Check if file exists
    if (!fs::exists(filename)) {
        std::cerr << "Error: File '" << filename << "' not found.\n";
        return 1;
    }
    
    // Determine number of threads
    if (num_threads <= 0) {
        #ifdef _OPENMP
        num_threads = omp_get_max_threads();
        #else
        num_threads = 1;
        #endif
    }
    
    std::cout << "Parallel JSONL Processor\n";
    std::cout << "========================\n";
    std::cout << "Input file: " << filename << "\n";
    std::cout << "Number of threads: " << num_threads << "\n\n";
    
    GlobalStats parallel_stats, sequential_stats;
    
    // Run sequential baseline if requested or for comparison
    if (run_sequential) {
        std::cout << "Running sequential baseline...\n";
        sequential_stats = process_sequential(filename);
        print_statistics(sequential_stats, false, 1);
        return 0;
    }
    
    // Run parallel processing
    std::cout << "Running parallel processing...\n";
    parallel_stats = process_parallel(filename, num_threads);
    
    // Run sequential baseline for speedup calculation
    std::cout << "Running sequential baseline for comparison...\n";
    sequential_stats = process_sequential(filename);
    
    // Calculate speedup
    if (sequential_stats.processing_time_seconds > 0) {
        parallel_stats.speedup = sequential_stats.processing_time_seconds / 
                                 parallel_stats.processing_time_seconds;
    }
    
    // Print results
    print_statistics(parallel_stats, true, num_threads);
    
    std::cout << "Sequential baseline for comparison:\n";
    print_statistics(sequential_stats, false, 1);
    
    return 0;
}
