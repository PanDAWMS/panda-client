import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import traceback
import uuid

# set modules for unpickling in client-light
try:
    from pandaserver.taskbuffer import JobSpec
except ImportError:
    import pandaclient

    sys.modules["pandaserver"] = pandaclient
    from . import JobSpec

    sys.modules["pandaserver.taskbuffer.JobSpec"] = JobSpec
    JobSpec.JobSpec.__module__ = "pandaserver.taskbuffer.JobSpec"

    from . import FileSpec

    sys.modules["pandaserver.taskbuffer.FileSpec"] = FileSpec
    FileSpec.FileSpec.__module__ = "pandaserver.taskbuffer.FileSpec"


# exit codes of the client commands
EC_Config = 10
EC_CMT = 20
EC_Extractor = 30
EC_Post = 50
EC_Archive = 60
EC_Submit = 90

# range of task priorities users can set. JEDI resets values outside it to the default 1000
MIN_USER_TASK_PRIORITY = 900
MAX_USER_TASK_PRIORITY = 1100


def user_task_priority(value):
    """argparse type for --priority: an integer between MIN_USER_TASK_PRIORITY and MAX_USER_TASK_PRIORITY

    args:
        value: the option value as given on the command line

    returns:
        the priority as an int. Raises argparse.ArgumentTypeError when it is not an integer or out of range
    """
    try:
        priority = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid int value: '{value}'")
    if not MIN_USER_TASK_PRIORITY <= priority <= MAX_USER_TASK_PRIORITY:
        raise argparse.ArgumentTypeError(f"{priority} is out of range, it must be between {MIN_USER_TASK_PRIORITY} and {MAX_USER_TASK_PRIORITY}")
    return priority


# options obsolete in both pathena and prun
COMMON_OBSOLETE_OPTIONS = [
    "--cloud",
    "--configJEM",
    "--crossSite",
    "--dbRunNumber",
    "--disableRebrokerage",
    "--enableJEM",
    "--eventPickStagedDS",
    "--express",
    "--individualOutDS",
    "--libDS",
    "--long",
    "--myproxy",
    "--outputPath",
    "--provenanceID",
    "--removedDS",
    "--seriesLabel",
    "--skipScan",
    "--transferredDS",
    "--useChirpServer",
    "--useContElementBoundary",
    "--useGOForOutput",
    "--useOldStyleOutput",
    "--useShortLivedReplicas",
    "--useSiteGroup",
]

# options obsolete in pathena w.r.t. version 0.4.9
PATHENA_OBSOLETE_OPTIONS = COMMON_OBSOLETE_OPTIONS + [
    "--ara",
    "--araOutFile",
    "--ares",
    "--blong",
    "--burstSubmit",
    "--corCheck",
    "--mcData",
    "--nCavPerJob",
    "--nHighMinPerJob",
    "--nLowMinPerJob",
    "--nMinPerJob",
    "--nSkipFiles",
    "--noLock",
    "--notUseTagLookup",
    "--panda_cacheSrvURL",
    "--panda_dbRelease",
    "--panda_devidedByGUID",
    "--panda_eventPickRunEvtDat",
    "--panda_fullPathJobOs",
    "--panda_inDS",
    "--panda_inDSForEP",
    "--panda_jobsetID",
    "--panda_origFullExecString",
    "--panda_parentJobsetID",
    "--panda_runConfig",
    "--panda_singleLine",
    "--panda_srcName",
    "--panda_srvURL",
    "--panda_suppressMsg",
    "--panda_tagParentFile",
    "--panda_trf",
    "--parentDS",
    "--prestage",
    "--removeBurstLimit",
    "--removeFileList",
    "--splitWithNthFiledOfLFN",
    "--tagQuery",
    "--tagStreamRef",
    "--useAIDA",
    "--useExperimental",
    "--useNthFieldForLFN",
    "--useTagInTRF",
]

# options obsolete in prun w.r.t. version 0.6.25
PRUN_OBSOLETE_OPTIONS = COMMON_OBSOLETE_OPTIONS + [
    "--buildInLastChunk",
    "--eventPickNumSites",
    "--eventPickSkipDaTRI",
    "--forceStagedSecondary",
    "--loadXML",
    "--manaVer",
    "--requireLFC",
    "--safetySize",
    "--useMana",
    "--useRucio",
]


# wrapper for uuidgen
def wrappedUuidGen():
    return str(uuid.uuid4())


# check if a --allowNoOutput pattern matches the end of an output filename template
def match_allow_no_output(pattern, lfn):
    if pattern == "":
        return False
    return re.search(f"^.*{pattern}$", lfn) is not None


# make JEDI job parameter
def makeJediJobParam(
    lfn,
    dataset,
    paramType,
    padding=True,
    hidden=False,
    expand=False,
    include="",
    exclude="",
    nFilesPerJob=None,
    offset=0,
    destination="",
    token="",
    useNumFilesAsRatio=False,
    randomAtt=False,
    reusableAtt=False,
    allowNoOutput=None,
    outDS=None,
    file_list=None,
):
    dictItem = {}
    if paramType == "output":
        dictItem["type"] = "template"
        dictItem["value"] = lfn
        dictItem["param_type"] = paramType
        dictItem["dataset"] = dataset
        dictItem["container"] = dataset
        if destination != "":
            dictItem["destination"] = destination
        if token != "":
            dictItem["token"] = token
        if not padding:
            dictItem["padding"] = padding
        if allowNoOutput is not None:
            if any(match_allow_no_output(tmpPatt, lfn) for tmpPatt in allowNoOutput):
                dictItem["allowNoOutput"] = True
    elif paramType == "input":
        dictItem["type"] = "template"
        dictItem["value"] = lfn
        dictItem["param_type"] = paramType
        dictItem["dataset"] = dataset
        if offset > 0:
            dictItem["offset"] = offset
        if include != "":
            dictItem["include"] = include
        if exclude != "":
            dictItem["exclude"] = exclude
        if expand:
            dictItem["expand"] = expand
        elif outDS:
            dictItem["consolidate"] = f"{'.'.join(outDS.split('.')[:2])}.{wrappedUuidGen()}/"
        if nFilesPerJob not in [None, 0]:
            if useNumFilesAsRatio:
                dictItem["ratio"] = nFilesPerJob
            else:
                dictItem["nFilesPerJob"] = nFilesPerJob
        if file_list:
            dictItem["files"] = file_list
    if hidden:
        dictItem["hidden"] = hidden
    if randomAtt:
        dictItem["random"] = True
    if reusableAtt:
        dictItem["reusable"] = True
    return [dictItem]


# get dataset name and num of files for a stream
def getDatasetNameAndNumFiles(streamDS, nFilesPerJob, streamName):
    if streamDS == "":
        # read from stdin
        print(f"\nThis job uses {streamName} stream")
        while True:
            streamDS = input(f"Enter dataset name for {streamName}: ")
            streamDS = streamDS.strip()
            if streamDS != "":
                break
    # number of files per one signal
    if nFilesPerJob < 0:
        while True:
            tmpStr = input(f"Enter the number of {streamName} files per job : ")
            try:
                nFilesPerJob = int(tmpStr)
                break
            except Exception:
                pass

    return streamDS, nFilesPerJob


# convert UTF-8 to ASCII in json dumps
def unicodeConvert(input):
    if isinstance(input, dict):
        retMap = {}
        for tmpKey in input:
            tmpVal = input[tmpKey]
            retMap[unicodeConvert(tmpKey)] = unicodeConvert(tmpVal)
        return retMap
    if isinstance(input, list):
        retList = []
        for tmpItem in input:
            retList.append(unicodeConvert(tmpItem))
        return retList
    if isinstance(input, str):
        return input.encode("ascii", "ignore").decode()
    return input


# decode json with ASCII
def decodeJSON(input_file):
    with open(input_file) as f:
        return json.load(f, object_hook=unicodeConvert)


# replacement for commands
def commands_get_status_output(com):
    data = ""
    try:
        # for python 2.6
        # data = subprocess.check_output(com, shell=True, universal_newlines=True, stderr=subprocess.STDOUT)
        p = subprocess.Popen(
            com,
            shell=True,
            universal_newlines=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        data, unused_err = p.communicate()
        return_code = p.poll()
        if return_code:
            ex = subprocess.CalledProcessError(return_code, com)
            raise ex
        status = 0
    except subprocess.CalledProcessError as ex:
        # for python 2.6
        # data = ex.output
        status = ex.returncode
    if data[-1:] == "\n":
        data = data[:-1]
    return status, data


def commands_get_output(com):
    return commands_get_status_output(com)[1]


def commands_fail_on_non_zero_exit_status(
    com,
    error_status_on_failure,
    verbose_cmd=False,
    verbose_output=False,
    logger=None,
    error_log_msg="",
):
    # print command if verbose
    if verbose_cmd:
        print(com)

    # execute command, get status code and message printed by the command
    status, data = commands_get_status_output(com)

    # fail for non zero exit status
    if status != 0:
        if not verbose_cmd:
            print(com)
        # print error message before failing
        print(data)
        # report error message if logger and log message have been provided
        if logger and error_log_msg:
            logger.error(error_log_msg)

        if isinstance(error_status_on_failure, int):
            # use error status provided to the function
            sys.exit(error_status_on_failure)
        elif error_status_on_failure == "sameAsStatus":
            # use error status exit code returned
            # by the execution of the command
            sys.exit(status)
        else:
            # default exit status otherwise
            sys.exit(1)

    # print command output message if verbose
    if verbose_output and data:
        print(data)

    return status, data


# decorator to run with the original environment
def run_with_original_env(func):
    def new_func(*args, **kwargs):
        if "LD_LIBRARY_PATH_ORIG" in os.environ and "LD_LIBRARY_PATH" in os.environ:
            os.environ["LD_LIBRARY_PATH_RESERVE"] = os.environ["LD_LIBRARY_PATH"]
            os.environ["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH_ORIG"]
        if "PYTHONPATH_ORIG" in os.environ:
            os.environ["PYTHONPATH_RESERVE"] = os.environ["PYTHONPATH"]
            os.environ["PYTHONPATH"] = os.environ["PYTHONPATH_ORIG"]
        if "PYTHONHOME_ORIG" in os.environ and os.environ["PYTHONHOME_ORIG"] != "":
            if "PYTHONHOME" in os.environ:
                os.environ["PYTHONHOME_RESERVE"] = os.environ["PYTHONHOME"]
            os.environ["PYTHONHOME"] = os.environ["PYTHONHOME_ORIG"]
        try:
            return func(*args, **kwargs)
        except Exception as e:
            print(f"{e} {traceback.format_exc()}")
            raise e
        finally:
            if "LD_LIBRARY_PATH_RESERVE" in os.environ:
                os.environ["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH_RESERVE"]
            if "PYTHONPATH_RESERVE" in os.environ:
                os.environ["PYTHONPATH"] = os.environ["PYTHONPATH_RESERVE"]
            if "PYTHONHOME_RESERVE" in os.environ:
                os.environ["PYTHONHOME"] = os.environ["PYTHONHOME_RESERVE"]

    return new_func


# run commands with the original environment
@run_with_original_env
def commands_get_output_with_env(com):
    return commands_get_output(com)


@run_with_original_env
def commands_get_status_output_with_env(com):
    return commands_get_status_output(com)


# parse secondary dataset option
def parse_secondary_datasets_opt(secondaryDSs):
    if secondaryDSs != "":
        # parse
        tmpMap = {}
        for tmpItem in secondaryDSs.split(","):
            if "#" in tmpItem:
                tmpItems = tmpItem.split("#")
            else:
                tmpItems = tmpItem.split(":")
            if 3 <= len(tmpItems) <= 6:
                tmpDsName = tmpItems[2]
                # change ^ to ,
                tmpDsName = tmpDsName.replace("^", ",")
                # make map
                tmpMap[tmpDsName] = {
                    "nFiles": int(tmpItems[1]),
                    "streamName": tmpItems[0],
                    "pattern": "",
                    "nSkip": 0,
                    "files": [],
                }
                # using filtering pattern
                if len(tmpItems) >= 4 and tmpItems[3]:
                    tmpMap[tmpItems[2]]["pattern"] = tmpItems[3]
                # nSkip
                if len(tmpItems) >= 5 and tmpItems[4]:
                    tmpMap[tmpItems[2]]["nSkip"] = int(tmpItems[4])
                # files
                if len(tmpItems) >= 6 and tmpItems[5]:
                    with open(tmpItems[5]) as f:
                        for line in f:
                            line = line.strip()
                            if line:
                                tmpMap[tmpItems[2]]["files"].append(line)
            else:
                errStr = f"Wrong format {tmpItem} in --secondaryDSs. Must be StreamName:nFiles:DatasetName[:Pattern[:nSkipFiles[:FileNameList]]]"
                return False, errStr
        # set
        secondaryDSs = tmpMap
    else:
        secondaryDSs = {}
    return True, secondaryDSs


# convert datetime to string
class NonJsonObjectEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime.datetime):
            return {"_datetime_object": obj.strftime("%Y-%m-%d %H:%M:%S.%f")}
        return json.JSONEncoder.default(self, obj)


# hook for json decoder
def as_python_object(dct):
    if "_datetime_object" in dct:
        return datetime.datetime.strptime(str(dct["_datetime_object"]), "%Y-%m-%d %H:%M:%S.%f")
    return dct


# dump jobs to serialized json
def dump_jobs_json(jobs):
    state_objects = []
    for job_spec in jobs:
        state_objects.append(job_spec.dump_to_json_serializable())
    return json.dumps(state_objects, cls=NonJsonObjectEncoder)


# load dictionary list into jobs
def load_jobs(job_dicts):
    jobs = []
    for job_dict in job_dicts:
        job_spec = JobSpec.JobSpec()
        try:
            job_spec.load_from_dict(job_dict)
        except Exception:
            job_spec = None
        jobs.append(job_spec)
    return jobs


# ask a yes/no question and return answer
def query_yes_no(question):
    prompt = "[y/n]: "
    valid = {"yes": True, "y": True, "ye": True, "no": False, "n": False}
    info_str = " (Use -y if you are confident and want to skip this question) "
    while True:
        sys.stdout.write(question + info_str + prompt)
        choice = input().lower()
        if choice in valid:
            return valid[choice]
        sys.stdout.write("Please respond with 'y' or 'n'")


# remove obsolete options from the argument list, warning the user about each one
def remove_obsolete_options(arguments, obsolete_options):
    for argument in arguments[1:]:
        option_name = argument.split("=", 1)[0]
        if option_name in obsolete_options:
            print(f"!!WARNING!! option {option_name} is obsolete and will be ignored. Please update your command line arguments.\n")
            arguments.remove(argument)
