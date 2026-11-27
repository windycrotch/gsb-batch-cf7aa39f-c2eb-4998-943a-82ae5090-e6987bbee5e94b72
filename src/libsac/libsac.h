#ifndef CODEC_H
#define CODEC_H

#include <stdexcept>
#include <string>

#include "../file/wav.h"
#include "../file/sac.h"
#include "cost.h"
#include "profile.h"
#include "../opt/dds.h"
#include "../opt/de.h"
#include "../opt/cma.h"

// Thrown on any violation of the codec invariants (truncated/tampered input,
// sub-frame coverage mismatch, header/payload inconsistency ...).
// Callers must treat this as a hard failure and must not keep partial output.
class SacCodecError : public std::runtime_error
{
  public:
    explicit SacCodecError(const std::string &msg):std::runtime_error(msg){}
};

class FrameCoder {
  public:
    enum SearchCost {L1,RMS,Entropy,Golomb,Bitplane};
    enum SearchMethod {DDS,DE,CMA};

    typedef std::vector <std::vector<int32_t>> tch_samples;

    struct toptim_cfg {
      OptDDS::DDSCfg dds_cfg;
      OptDE::DECfg de_cfg;
      OptCMA::CMACfg cma_cfg;
      int reset=0;
      double fraction=0;
      int maxnfunc=0;
      int num_threads=0;
      double sigma=0.2;
      int optk=4;
      SearchMethod optimize_search=SearchMethod::DDS;
      SearchCost optimize_cost=SearchCost::Entropy;
    };
    struct tsac_cfg {
      int optimize=0;
      int sparse_pcm=1;
      int zero_mean=1;
      int max_framelen=20;
      int verbose_level=0;
      int stereo_ms=0;
      int mt_mode=2;
      int adapt_block=1;

      toptim_cfg ocfg;
      SacProfile profiledata;
    };
    FrameCoder(int numchannels,int framesize,const tsac_cfg &sac_cfg);
    void SetNumSamples(int nsamples){numsamples_=nsamples;};
    int GetNumSamples(){return numsamples_;};
    void Predict();
    void Unpredict();
    void Encode();
    void Decode();
    void WriteEncoded(AudioFile &fout);
    // remaining_samples: number of samples the decode loop still has to consume.
    // Every frame header is checked against it; a mismatch throws SacCodecError.
    void ReadEncoded(AudioFile &fin,uint32_t remaining_samples);
    std::vector <std::vector<int32_t>>samples,error,s2u_error,s2u_error_map,pred;
    std::vector <BufIO> encoded,enc_temp1,enc_temp2;
    std::vector <SacProfile::FrameStats> framestats;

    static int WriteBlockHeader(std::fstream &file, const std::vector<SacProfile::FrameStats> &framestats, int ch);
    static int ReadBlockHeader(std::fstream &file, std::vector<SacProfile::FrameStats> &framestats, int ch);
  private:
    // hard-limit for decoded value ranges: 24-bit PCM spans at most 2^24,
    // anything larger can only come from a corrupt header and would trigger
    // gigantic allocations in the sparse-pcm map
    static constexpr int64_t MAX_VALUE_RANGE = 1LL<<26;
    void CheckBlockHeader(int ch,uint32_t remaining_samples,
                          std::streamoff file_left,uint32_t frame_numsamples) const;
    void CnvError_S2U(const tch_samples &error,int numsamples);
    void SetParam(Predictor::tparam &param,const SacProfile &profile,bool optimize=false);
    void PrintProfile(SacProfile &profile);
    void EncodeProfile(const SacProfile &profile,std::vector <uint8_t>&buf);
    void DecodeProfile(SacProfile &profile,const std::vector <uint8_t>&buf);
    void AnalyseMonoChannel(int ch, int numsamples);
    double AnalyseStereoChannel(int ch0, int ch1, int numsamples);
    void ApplyMs(int ch0, int ch1, int numsamples);
    //void InterChannel(int ch0,int ch1,int numsamples);
    int EncodeMonoFrame_Normal(int ch,int numsamples,BufIO &buf);
    int EncodeMonoFrame_Mapped(int ch,int numsamples,BufIO &buf);
    void Optimize(const FrameCoder::toptim_cfg &ocfg,SacProfile &profile,const std::vector<int>&params_to_optimize);
    double GetCost(const CostFunction *func,const tch_samples &samples,std::size_t samples_to_optimize) const;
    void PredictFrame(const SacProfile &profile,tch_samples &error,int from,int numsamples,bool optimize);
    void UnpredictFrame(const SacProfile &profile,int numsamples);
    double CalcRemapError(int ch, int numsamples);
    void EncodeMonoFrame(int ch,int numsamples);
    void DecodeMonoFrame(int ch,int numsamples);
    int numchannels_,framesize_,numsamples_;
    int profile_size_bytes_;
    SacProfile base_profile;
    tsac_cfg cfg;
};

class Codec {
  enum ErrorCode {COULD_NOT_WRITE};
  struct tsub_frame {
    int state=-1;
    int start=0;
    int length=0;
  };
  public:
    Codec(){};
    Codec(FrameCoder::tsac_cfg &sac_cfg):cfg(sac_cfg) {};
    int EncodeFile(Wav &myWav,Sac &mySac);
    // throws SacCodecError on any invariant violation; the caller is
    // responsible for removing the partial output on failure
    int DecodeFile(Sac &mySac,Wav &myWav);
    void ScanFrames(Sac &mySac);
  private:
    std::vector<Codec::tsub_frame> Analyse(const std::vector <std::vector<int32_t>>&samples,int blocksamples,int min_frame_length,int samples_read);
    // encoder side invariant: the sub-frame sequence must cover [0,samples_read)
    // exactly - contiguous, non-overlapping and with a total length equal to
    // the number of samples read in this read(). Throws before any block is
    // written when the invariant does not hold.
    void VerifySubFrames(const std::vector<Codec::tsub_frame> &sub_frames,int samples_read) const;
    void PushState(std::vector<Codec::tsub_frame> &sub_frames,Codec::tsub_frame &curframe,int min_frame_length,int block_state=-1,int samples_block=0);
    std::pair<double,double> AnalyseSparse(std::span<const int32_t> buf);
    void PrintProgress(int samplesprocessed,int totalsamples);
    FrameCoder::tsac_cfg cfg;
    //int framesize;
};

#endif
