namespace ParadoxReader
{
    public abstract partial class ParadoxCondition
    {
        public abstract bool IsDataOk(ParadoxReader.ParadoxRecord dataRec);
        public abstract bool IsIndexPossible(ParadoxReader.ParadoxRecord indexRec, ParadoxReader.ParadoxRecord nextRec);

        /// <summary>Index-range test for a case-insensitive index, whose string keys are stored uppercased.</summary>
        internal virtual bool IsIndexPossible(ParadoxReader.ParadoxRecord indexRec, ParadoxReader.ParadoxRecord nextRec, bool ignoreCase)
        {
            return IsIndexPossible(indexRec, nextRec);
        }
    }
}
